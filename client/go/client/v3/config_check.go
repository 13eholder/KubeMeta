package clientv3

import (
	"math"
	"strings"

	"go.uber.org/zap"
)

type unsupportedConfigError struct {
	Field  string
	Reason string
}

func (e *unsupportedConfigError) Error() string {
	return "clientv3: unsupported config " + e.Field + ": " + e.Reason
}

func unsupportedConfig(field, reason string) error {
	return &unsupportedConfigError{Field: field, Reason: reason}
}

func validateConfig(cfg Config) error {
	if len(cfg.Endpoints) == 0 {
		return unsupportedConfig("Endpoints", "at least one scheduler bootstrap endpoint is required")
	}
	for _, endpoint := range cfg.Endpoints {
		if _, err := dialTarget(endpoint); err != nil {
			return err
		}
	}
	if cfg.MaxUnaryRetries > uint(math.MaxInt-1) {
		return unsupportedConfig("MaxUnaryRetries", "1+MaxUnaryRetries must stay a positive attempt count")
	}
	unsupported := []struct {
		field   string
		present bool
	}{
		{"AutoSyncInterval", cfg.AutoSyncInterval != 0},
		{"DialKeepAliveTime", cfg.DialKeepAliveTime != 0},
		{"DialKeepAliveTimeout", cfg.DialKeepAliveTimeout != 0},
		{"MaxCallSendMsgSize", cfg.MaxCallSendMsgSize != 0},
		{"MaxCallRecvMsgSize", cfg.MaxCallRecvMsgSize != 0},
		{"TLS", cfg.TLS != nil},
		{"Username", cfg.Username != ""},
		{"Password", cfg.Password != ""},
		{"RejectOldCluster", cfg.RejectOldCluster},
		{"DialOptions", len(cfg.DialOptions) != 0},
		{"PermitWithoutStream", cfg.PermitWithoutStream},
		{"BackoffJitterFraction", cfg.BackoffJitterFraction != 0},
	}
	for _, field := range unsupported {
		if field.present {
			return unsupportedConfig(field.field, "not supported by the KubeMeta client")
		}
	}
	return nil
}

func dialTarget(endpoint string) (string, error) {
	target := strings.TrimSpace(endpoint)
	if target == "" {
		return "", unsupportedConfig("Endpoints", "endpoint must not be empty")
	}
	if rest, ok := strings.CutPrefix(target, "http://"); ok {
		target = rest
	} else if strings.Contains(target, "://") {
		return "", unsupportedConfig("Endpoints", "only http endpoints are supported")
	}
	if target == "" || strings.Contains(target, "/") {
		return "", unsupportedConfig("Endpoints", "endpoint must be host:port")
	}
	return target, nil
}

func newLogger(cfg Config) (*zap.Logger, error) {
	if cfg.Logger != nil {
		return cfg.Logger, nil
	}
	if cfg.LogConfig != nil {
		logger, err := cfg.LogConfig.Build()
		if err != nil {
			return nil, unsupportedConfig("LogConfig", err.Error())
		}
		return logger, nil
	}
	return zap.NewNop(), nil
}
