//go:build linux && realbench

package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/redisstore"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const drainLimit = 120 * time.Second

var db *mongo.Database
var mysql *sql.DB
var routes *redisstore.RouteStore
var admin *kadm.Client

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
func backend() {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	m, err := mongo.Connect(ctx, options.Client().ApplyURI(os.Getenv("SHIPIM_MONGO_URI")))
	must(err)
	db = m.Database("shipim")
	nr, err := db.Collection("im_msg_index").CountDocuments(ctx, bson.M{})
	must(err)
	if nr != 0 {
		log.Fatal("test requires empty timeline")
	}
	mysql, err = sql.Open("mysql", os.Getenv("SHIPIM_MYSQL_DSN"))
	must(err)
	must(mysql.PingContext(ctx))
	routes = redisstore.NewRouteStore(redis.NewClient(&redis.Options{Addr: "redis:6379"}))
	client, err := kgo.NewClient(kgo.SeedBrokers("kafka:9092"))
	must(err)
	admin = kadm.NewClient(client)
}

func setupGroups() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	now := time.Now().UnixMilli()
	diffMode := int(domain.DiffusionWrite)
	if *groupSize > 200 {
		diffMode = int(domain.DiffusionRead)
	}
	for g := 0; g < *groupCount; g++ {
		convID := groupConvID(g)
		groupID := strings.TrimPrefix(convID, "g:")
		_, err := mysql.ExecContext(ctx,
			`INSERT INTO im_groups (app_id, conv_id, group_id, member_version, muted_all, diffusion_mode, mode_switch_seq, created_at, updated_at)
			 VALUES ('gourmet', ?, ?, 1, 0, ?, 0, ?, ?)
			 ON DUPLICATE KEY UPDATE diffusion_mode = VALUES(diffusion_mode), updated_at = VALUES(updated_at)`,
			convID, groupID, diffMode, now, now,
		)
		must(err)
		baseUID := g * (*groupSize)
		const chunk = 500
		for off := 0; off < *groupSize; off += chunk {
			end := min(off+chunk, *groupSize)
			var sbMem, sbConv strings.Builder
			sbMem.WriteString("INSERT IGNORE INTO im_group_members (app_id, conv_id, user_id, join_min_seq, membership_version, role, joined_at) VALUES ")
			sbConv.WriteString("INSERT IGNORE INTO im_user_conversations (app_id, user_id, conv_id, conv_type, member_status, membership_version, min_seq, max_seq, has_read_seq, summary_seq) VALUES ")
			memArgs := make([]any, 0, (end-off)*3)
			convArgs := make([]any, 0, (end-off)*3)
			for i := off; i < end; i++ {
				uid := uint64(baseUID + i + 1)
				if i > off {
					sbMem.WriteByte(',')
					sbConv.WriteByte(',')
				}
				sbMem.WriteString("('gourmet', ?, ?, 0, 1, 0, ?)")
				memArgs = append(memArgs, convID, uid, now)
				sbConv.WriteString("('gourmet', ?, ?, ?, 1, 1, 0, 0, 0, 0)")
				convArgs = append(convArgs, uid, convID, int(domain.ConvTypeGroup))
			}
			_, err = mysql.ExecContext(ctx, sbMem.String(), memArgs...)
			must(err)
			_, err = mysql.ExecContext(ctx, sbConv.String(), convArgs...)
			must(err)
		}
	}
	fmt.Printf("seeded %d large group(s) x %d members (diffusion_mode=%d)\n", *groupCount, *groupSize, diffMode)
}
func address(i int) string { return "127.0.0.1:" + strconv.Itoa(9001+i%2) }
func token(uid uint64) string {
	t, e := domain.SignAccessToken(os.Getenv("SHIPIM_TOKEN_SECRET"), "gourmet", uid, time.Now().Add(time.Hour))
	must(e)
	return t
}
func verifyFD(_ int, _ uint64, _ net.Conn) error { return nil } // 在两个网关进程中统一核对。
func report(tag string) {
	fmt.Printf("%s t=%.3f login=%d fail=%d close=%d ping=%d pong=%d sent=%d ack=%d reject=%d received=%d self=%d dup=%d invalid=%d writeErr=%d\n", tag, time.Since(origin).Seconds(), ready.Load(), fail.Load(), closed.Load(), pings.Load(), pongs.Load(), written.Load(), accepted.Load(), rejected.Load(), received.Load(), self.Load(), dup.Load(), invalid.Load(), writeFail.Load())
}

// 网关原生 epoll 的事件数据是完整的 64 位 connID。逐个核对，排除 Go 自带的网络轮询器。
func epollCount(j int) int {
	baseDir := "/proc/" + os.Getenv("GW_PID_"+strconv.Itoa(j+1))
	expected := make(map[uint64]bool)
	for i := j; i < len(ids); i += 2 {
		expected[ids[i]] = true
	}
	files, err := os.ReadDir(baseDir + "/fd")
	must(err)
	for _, f := range files {
		link, _ := os.Readlink(baseDir + "/fd/" + f.Name())
		if link != "anon_inode:[eventpoll]" {
			continue
		}
		fd, e := os.Open(baseDir + "/fdinfo/" + f.Name())
		must(e)
		s := bufio.NewScanner(fd)
		for s.Scan() {
			line := s.Text()
			if !strings.HasPrefix(line, "tfd:") {
				continue
			}
			_, data, ok := strings.Cut(line, "data:")
			if !ok {
				continue
			}
			u, e := strconv.ParseUint(strings.Fields(data)[0], 16, 64)
			if e == nil {
				delete(expected, u)
			}
		}
		must(s.Err())
		fd.Close()
	}
	return (len(ids)+1-j)/2 - len(expected)
}
func validateStart() bool {
	a, b := epollCount(0), epollCount(1)
	fmt.Printf("kernel epoll matching connIDs gw1=%d gw2=%d\n", a, b)
	return a+b == *n && validateEnd() == *n
}
func validateEnd() int {
	valid := 0
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := 0; i < len(ids); i += 500 {
		users := make([]uint64, min(500, len(ids)-i))
		for j := range users {
			users[j] = uint64(i + j + 1)
		}
		rs, e := routes.BatchGetUserRoutes(ctx, "gourmet", users)
		must(e)
		for _, uid := range users {
			for _, r := range rs[uid] {
				if r.ConnID == ids[uid-1] && r.UserID == uid && r.GatewayID == fmt.Sprintf("gw-%d", 1+(uid-1)%2) {
					valid++
					break
				}
			}
		}
	}
	fmt.Printf("Redis valid routes=%d\n", valid)
	return valid
}
func audit(tag string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ends, e := admin.ListEndOffsets(ctx, "shipim.messages")
	if e != nil {
		fmt.Println(e)
		return false
	}
	commits, e := admin.FetchOffsets(ctx, "shipim-transfer")
	if e != nil {
		fmt.Println(e)
		return false
	}
	var produced, consumed int64
	for _, p := range ends["shipim.messages"] {
		if p.Err != nil {
			fmt.Println(p.Err)
			return false
		}
		produced += p.Offset
	}
	for _, p := range commits["shipim.messages"] {
		if p.Err != nil {
			fmt.Println(p.Err)
			return false
		}
		if p.At > 0 {
			consumed += p.At
		}
	}
	cur, e := db.Collection("im_conv_heads").Aggregate(ctx, mongo.Pipeline{bson.D{{Key: "$group", Value: bson.M{"_id": nil, "committed": bson.M{"$sum": "$committed_seq"}, "projected": bson.M{"$sum": "$projected_seq"}}}}})
	if e != nil {
		fmt.Println(e)
		return false
	}
	var results []struct{ Committed, Projected int64 }
	if e = cur.All(ctx, &results); e != nil {
		fmt.Println(e)
		return false
	}
	var committed, projected int64
	if len(results) > 0 {
		committed = results[0].Committed
		projected = results[0].Projected
	}
	var rows, sum int64
	e = mysql.QueryRowContext(ctx, "SELECT COUNT(*),COALESCE(SUM(summary_seq),0) FROM im_user_conversations WHERE app_id='gourmet'").Scan(&rows, &sum)
	if e != nil {
		fmt.Println(e)
		return false
	}
	fmt.Printf("audit %s t=%.3f KafkaEnd=%d groupOffset=%d lag=%d MongoCommitted=%d projected=%d MySQLRows=%d sumSummarySeq=%d\n", tag, time.Since(origin).Seconds(), produced, consumed, produced-consumed, committed, projected, rows, sum)
	if tag != "final" {
		return true
	}
	return verifyBuckets() && produced == int64(len(dl)) && consumed == produced && committed == produced && projected == produced
}
func verifyBuckets() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cur, e := db.Collection("im_msg_buckets").Find(ctx, bson.M{"app_id": "gourmet"})
	must(e)
	defer cur.Close(ctx)
	var unique, bad, alsoReceived int
	seen := make([]bool, len(dl))
	for cur.Next(ctx) {
		var b struct {
			Msgs map[string]struct {
				ID      string `bson:"client_msg_id"`
				Sender  uint64 `bson:"sender_id"`
				Payload []byte `bson:"payload"`
				Conv    string `bson:"conv_id"`
			} `bson:"msgs"`
		}
		must(cur.Decode(&b))
		for _, m := range b.Msgs {
			k, e := strconv.Atoi(m.ID)
			if isGroupMode() {
				gIdx := k % *groupCount
				expectSender := uint64(gIdx*(*groupSize) + (k/(*groupCount))%(*groupSize) + 1)
				if e != nil || k < 0 || k >= len(dl) || seen[k] || m.Sender != expectSender || m.Conv != groupConvID(gIdx) || !bytes.Equal(m.Payload, body) {
					bad++
					continue
				}
			} else if e != nil || k < 0 || k >= len(dl) || seen[k] || m.Sender != uint64(k%*active+1) || m.Conv != domain.PrivateConvID(m.Sender, uint64((k%*active^1)+1)) || !bytes.Equal(m.Payload, body) {
				bad++
				continue
			}
			seen[k] = true
			unique++
			if dl[k].Load() > 0 {
				alsoReceived++
			}
		}
	}
	must(cur.Err())
	fmt.Printf("Mongo checked unique=%d invalidOrDuplicate=%d alsoReceived=%d absentInScan=%d\n", unique, bad, alsoReceived, len(dl)-unique)
	return unique == len(dl) && bad == 0
}
