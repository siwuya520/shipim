// 本文件是 Login 进程（中台登录服务）的入口：负责渠道票据核验、权威租户令牌签发、
// 网关候选派发，并内嵌 Navigator 调度器实时同步在线网关列表。
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/etcdreg"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/infra/mysqlstore"
	"github.com/shipim/shipim/internal/login"
	"github.com/shipim/shipim/internal/navigator"
)

// 进程 1：独立部署的中台 Login 服务（支持持久 MySQL 唯一账号映射 + HMAC 渠道验票 + 权威租户令牌签发 + 内嵌 Navigator）。
//
// 启动顺序（不可随意调换）：
//  1. 解析配置并校验生产密钥与账号库：尽早失败，杜绝无鉴权签发令牌；
//  2. 监听退出信号：先建立停机通道，保证 Watch 与 HTTP 服务可统一收尾；
//  3. 初始化 Navigator 与 etcd 注册中心并启动 Gateway 节点 Watch：派发前必须有实时调度视图；
//  4. 装配令牌验签器、Login 服务、MySQL 账号库与渠道票据校验器：按配置逐级增强能力；
//  5. 最后启动 HTTP 服务并等待信号：服务完全就绪后才对外提供 /v1/login 等接口；
//  6. 停机时先停 Watch/etcd，再在超时内优雅关闭 HTTP，避免在途登录请求被硬切断。
func main() {
	// 解析命令行启动参数
	httpAddr := flag.String("http", "127.0.0.1:18080", "HTTP listen address (/v1/login, /v1/im/agent, /v1/im/dispatch)")
	etcdEndpoints := flag.String("etcd", "127.0.0.1:2379", "comma-separated etcd endpoints")
	etcdPrefix := flag.String("etcd-prefix", etcdreg.DefaultPrefix, "etcd gateway key prefix")
	mysqlDSN := flag.String("mysql", os.Getenv("SHIPIM_MYSQL_DSN"), "MySQL DSN for persistent AccountStore (empty = memory dev mode)")
	workers := flag.String("workers", "worker-1,worker-2", "comma-separated IM Worker service IDs")
	tokenSecret := flag.String("token-secret", os.Getenv("SHIPIM_TOKEN_SECRET"), "HMAC-SHA256 secret for signing/validating access tokens")
	partnerSecret := flag.String("partner-secret", os.Getenv("SHIPIM_PARTNER_SECRET"), "HMAC-SHA256 secret for verifying partner login tickets")
	dev := flag.Bool("dev", os.Getenv("SHIPIM_DEV_MODE") == "1", "enable local development defaults")
	flag.Parse()
	// 生产环境强制要求配置令牌密钥、渠道验票密钥与 MySQL 持久账号库
	if !*dev && (strings.TrimSpace(*tokenSecret) == "" || strings.TrimSpace(*partnerSecret) == "" || strings.TrimSpace(*mysqlDSN) == "") {
		log.Fatal("[login] production requires access-token secret, partner-ticket secret and MySQL account storage")
	}
	// 开启签名访问令牌时必须配套启用渠道验票器，防止未验票签发生产令牌
	if strings.TrimSpace(*tokenSecret) != "" && strings.TrimSpace(*partnerSecret) == "" {
		log.Fatal("[login] signed access tokens require a partner-ticket verifier")
	}

	// 监听系统终止信号，用于优雅停机
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 初始化内嵌 Navigator 调度器，并连接 etcd 动态同步在线 Gateway 列表
	nav := navigator.NewScheduler()
	reg, err := etcdreg.NewRegistry(splitCSV(*etcdEndpoints), *etcdPrefix)
	if err != nil {
		log.Fatalf("[login] connect etcd failed: %v", err)
	}
	defer reg.Close()

	// 启动 etcd Gateway 节点监听，实时更新调度视图
	stopWatch, err := reg.WatchGateways(ctx, nav)
	if err != nil {
		log.Fatalf("[login] etcd WatchGateways failed: %v", err)
	}
	defer stopWatch()

	// 初始化访问令牌签发与验签组件（未配置密钥时降级为开发模式内存实现）
	var auth domain.TokenAuthenticator
	if strings.TrimSpace(*tokenSecret) != "" {
		auth = domain.NewHMACTokenAuth(strings.TrimSpace(*tokenSecret))
	} else {
		log.Printf("[login] WARNING: running with demo memory.TokenAuth; set --token-secret or SHIPIM_TOKEN_SECRET in production")
		auth = &memory.TokenAuth{}
	}

	// 构造 Login 服务实例并绑定 Worker 列表与区服映射
	loginSvc := login.New(nav, auth, splitCSV(*workers), map[int32]string{1: "game-s1", 2: "game-s2"})

	// 配置了 MySQL 时挂载持久化账号存储，确保跨重启唯一 UID 映射
	if strings.TrimSpace(*mysqlDSN) != "" {
		accStore, err := mysqlstore.NewConvStore(ctx, strings.TrimSpace(*mysqlDSN))
		if err != nil {
			log.Fatalf("[login] connect mysql AccountStore failed: %v", err)
		}
		defer accStore.Close()
		loginSvc.SetAccountStore(accStore)
	}
	// 仅在 dev 模式且未配置生产密钥时开放演示登录接口
	if *dev && strings.TrimSpace(*tokenSecret) == "" {
		loginSvc.EnableDemoLogin()
	}
	// 配置了渠道密钥时启用 HMAC 渠道登录票据校验
	if strings.TrimSpace(*partnerSecret) != "" {
		loginSvc.SetPartnerVerifier(domain.NewHMACPartnerVerifier(strings.TrimSpace(*partnerSecret)))
	}

	// 启动 HTTP 服务（设置 ReadHeaderTimeout 防止慢头攻击）
	srv := &http.Server{Addr: *httpAddr, Handler: loginSvc.HTTPHandler(), ReadHeaderTimeout: 5 * time.Second}

	go func() {
		log.Printf("[login] started HTTP=%s | watching etcd=%s prefix=%s", *httpAddr, *etcdEndpoints, *etcdPrefix)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[login] http serve failed: %v", err)
		}
	}()

	// 等待退出信号并在 3 秒超时内优雅关闭 HTTP 服务
	<-ctx.Done()
	log.Println("[login] shutting down gracefully...")
	shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

// splitCSV 将逗号分隔的字符串拆分为去空白的非空切片。
func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
