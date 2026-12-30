package main

import (
	"flag"

	"github.com/xiaolai/ianus-go/pkg/account"
)

type proxyFlags struct {
	inherit bool
	url     string
}

func (p *proxyFlags) register(fs *flag.FlagSet) {
	fs.BoolVar(&p.inherit, "inherit-proxy", false, "inherit HTTP(S)_PROXY/ALL_PROXY/NO_PROXY from host env in isolated mode")
	fs.StringVar(&p.url, "proxy", "", "explicit proxy URL applied to HTTP_PROXY/HTTPS_PROXY/ALL_PROXY in isolated mode")
}

func (p *proxyFlags) enabled() bool {
	return p.inherit || p.url != ""
}

func (p *proxyFlags) toProxyConfig() account.ProxyConfig {
	return account.ProxyConfig{
		InheritHost: p.inherit,
		HTTPProxy:   p.url,
		HTTPSProxy:  p.url,
		ALLProxy:    p.url,
	}
}

func (p *proxyFlags) validatedConfig() (account.ProxyConfig, error) {
	cfg := p.toProxyConfig()
	if err := account.ValidateProxyConfig(cfg); err != nil {
		return account.ProxyConfig{}, err
	}
	return cfg, nil
}
