package config

import (
	"strings"
	"time"

	"github.com/spf13/viper"
)

type Config struct {
	App       AppConfig       `mapstructure:"app"`
	DB        DBConfig        `mapstructure:"db"`
	Redis     RedisConfig     `mapstructure:"redis"`
	GRPC      GRPCConfig      `mapstructure:"grpc"`
	Kafka     KafkaConfig     `mapstructure:"kafka"`
	Auth      AuthConfig      `mapstructure:"auth"`
	Gateway   GatewayConfig   `mapstructure:"gateway"`
	RateLimit RateLimitConfig `mapstructure:"ratelimit"`
}

type AppConfig struct {
	HTTPAddr            string        `mapstructure:"http_addr"`
	NodeID              int64         `mapstructure:"node_id"`
	LogLevel            string        `mapstructure:"log_level"`
	LogJSON             bool          `mapstructure:"log_json"`
	EnablePprof         bool          `mapstructure:"enable_pprof"`
	OrderTTL            time.Duration `mapstructure:"order_ttl"`
	OutboxPollInterval  time.Duration `mapstructure:"outbox_poll_interval"`
	ExpireScanInterval  time.Duration `mapstructure:"expire_scan_interval"`
	ShutdownGracePeriod time.Duration `mapstructure:"shutdown_grace_period"`
}

type DBConfig struct {
	Driver          string        `mapstructure:"driver"` // mysql | sqlite
	DSN             string        `mapstructure:"dsn"`
	MaxOpenConns    int           `mapstructure:"max_open_conns"`
	MaxIdleConns    int           `mapstructure:"max_idle_conns"`
	ConnMaxLifetime time.Duration `mapstructure:"conn_max_lifetime"`
}

type RedisConfig struct {
	Addr     string        `mapstructure:"addr"`
	Password string        `mapstructure:"password"`
	DB       int           `mapstructure:"db"`
	CacheTTL time.Duration `mapstructure:"cache_ttl"`
}

type GRPCConfig struct {
	ListenAddr     string        `mapstructure:"listen_addr"`
	TargetAddr     string        `mapstructure:"target_addr"`
	InternalToken  string        `mapstructure:"internal_token"`
	DefaultTimeout time.Duration `mapstructure:"default_timeout"`
}

type KafkaConfig struct {
	Enabled bool     `mapstructure:"enabled"`
	Brokers []string `mapstructure:"brokers"`
	Topic   string   `mapstructure:"topic"`
	GroupID string   `mapstructure:"group_id"`
}

type AuthConfig struct {
	JWTSecret        string        `mapstructure:"jwt_secret"`
	JWTTTL           time.Duration `mapstructure:"jwt_ttl"`
	CallbackSecret   string        `mapstructure:"callback_secret"`
	SignupBonusCents int64         `mapstructure:"signup_bonus_cents"`
	AdminUsername    string        `mapstructure:"admin_username"`
	AdminPassword    string        `mapstructure:"admin_password"`
}

type GatewayConfig struct {
	BaseURL string        `mapstructure:"base_url"`
	Timeout time.Duration `mapstructure:"timeout"`
}

type RateLimitConfig struct {
	Enabled  bool          `mapstructure:"enabled"`
	Requests int           `mapstructure:"requests"`
	Window   time.Duration `mapstructure:"window"`
}

func Load(configPath string) (*Config, error) {
	v := viper.New()
	setDefaults(v)

	v.SetEnvPrefix("PAYLEDGER")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	if configPath != "" {
		v.SetConfigFile(configPath)
		if err := v.ReadInConfig(); err != nil {
			return nil, err
		}
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func setDefaults(v *viper.Viper) {
	v.SetDefault("app.http_addr", ":8080")
	v.SetDefault("app.node_id", 1)
	v.SetDefault("app.log_level", "info")
	v.SetDefault("app.log_json", true)
	v.SetDefault("app.enable_pprof", true)
	v.SetDefault("app.order_ttl", 15*time.Minute)
	v.SetDefault("app.outbox_poll_interval", 500*time.Millisecond)
	v.SetDefault("app.expire_scan_interval", 5*time.Second)
	v.SetDefault("app.shutdown_grace_period", 10*time.Second)

	v.SetDefault("db.driver", "mysql")
	v.SetDefault("db.dsn", "root:root1234@tcp(127.0.0.1:3306)/payledger?charset=utf8mb4&parseTime=True&loc=Local")
	v.SetDefault("db.max_open_conns", 50)
	v.SetDefault("db.max_idle_conns", 15)
	v.SetDefault("db.conn_max_lifetime", 30*time.Minute)

	v.SetDefault("redis.addr", "127.0.0.1:6379")
	v.SetDefault("redis.password", "")
	v.SetDefault("redis.db", 0)
	v.SetDefault("redis.cache_ttl", 2*time.Minute)

	v.SetDefault("grpc.listen_addr", ":9090")
	v.SetDefault("grpc.target_addr", "127.0.0.1:9090")
	v.SetDefault("grpc.internal_token", "payledger-internal-rpc-secret")
	v.SetDefault("grpc.default_timeout", 3*time.Second)

	v.SetDefault("kafka.enabled", true)
	v.SetDefault("kafka.brokers", []string{"127.0.0.1:9092"})
	v.SetDefault("kafka.topic", "payledger.order.events")
	v.SetDefault("kafka.group_id", "payledger-benefit-consumer")

	v.SetDefault("auth.jwt_secret", "payledger-dev-jwt-secret-change-me")
	v.SetDefault("auth.jwt_ttl", 24*time.Hour)
	v.SetDefault("auth.callback_secret", "payledger-dev-callback-hmac-secret")
	v.SetDefault("auth.signup_bonus_cents", 0)
	v.SetDefault("auth.admin_username", "admin")
	v.SetDefault("auth.admin_password", "admin123456")

	v.SetDefault("gateway.base_url", "http://127.0.0.1:8089")
	v.SetDefault("gateway.timeout", 3*time.Second)

	v.SetDefault("ratelimit.enabled", true)
	v.SetDefault("ratelimit.requests", 60)
	v.SetDefault("ratelimit.window", time.Minute)
}
