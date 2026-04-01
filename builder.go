package nacos

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/nacos-group/nacos-sdk-go/v2/clients"
	"github.com/nacos-group/nacos-sdk-go/v2/common/constant"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/resolver"
)

func init() {
	resolver.Register(&builder{})
}

// schemeName for the urls
// All target URLs like 'nacos://.../...' will be resolved by this resolver
const schemeName = "nacos"

// builder implements resolver.Builder and use for constructing all consul resolvers
type builder struct{}

func (b *builder) Build(url resolver.Target, conn resolver.ClientConn, opts resolver.BuildOptions) (resolver.Resolver, error) {
	logx.Infof("[Nacos resolver] Build start url=%s endpoint=%s", url.URL.String(), url.Endpoint())
	tgt, err := parseURL(url.URL)
	if err != nil {
		logx.Errorf("[Nacos resolver] Build parseURL failed url=%s err=%v", url.URL.String(), err)
		return nil, errors.Wrap(err, "Wrong nacos URL")
	}

	host, ports, err := net.SplitHostPort(tgt.Addr)
	if err != nil {
		logx.Errorf("[Nacos resolver] Build split host port failed addr=%s err=%v", tgt.Addr, err)
		return nil, fmt.Errorf("failed parsing address error: %v", err)
	}
	port, _ := strconv.ParseUint(ports, 10, 16)
	logx.Infof("[Nacos resolver] Build target addr=%s service=%s group=%s namespace=%s clusters=%v timeout_raw=%s timeout_ms=%d",
		tgt.Addr, tgt.Service, tgt.GroupName, tgt.NamespaceID, tgt.Clusters, tgt.Timeout.String(), uint64(tgt.Timeout/time.Millisecond))

	sc := []constant.ServerConfig{
		*constant.NewServerConfig(host, port),
	}

	cc := &constant.ClientConfig{
		AppName:              tgt.AppName,
		NamespaceId:          tgt.NamespaceID,
		Username:             tgt.User,
		Password:             tgt.Password,
		TimeoutMs:            uint64(tgt.Timeout / time.Millisecond),
		NotLoadCacheAtStart:  tgt.NotLoadCacheAtStart,
		UpdateCacheWhenEmpty: tgt.UpdateCacheWhenEmpty,
	}

	if tgt.CacheDir != "" {
		cc.CacheDir = tgt.CacheDir
	}
	if tgt.LogDir != "" {
		cc.LogDir = tgt.LogDir
	}
	if tgt.LogLevel != "" {
		cc.LogLevel = tgt.LogLevel
	}

	cli, err := clients.NewNamingClient(vo.NacosClientParam{
		ServerConfigs: sc,
		ClientConfig:  cc,
	})
	if err != nil {
		logx.Errorf("[Nacos resolver] NewNamingClient failed host=%s port=%d service=%s namespace=%s err=%v",
			host, port, tgt.Service, tgt.NamespaceID, err)
		return nil, errors.Wrap(err, "Couldn't connect to the nacos API")
	}
	logx.Infof("[Nacos resolver] NewNamingClient ok host=%s port=%d service=%s namespace=%s group=%s",
		host, port, tgt.Service, tgt.NamespaceID, tgt.GroupName)

	ctx, cancel := context.WithCancel(context.Background())
	pipe := make(chan []string)

	instances, err := cli.SelectInstances(vo.SelectInstancesParam{
		ServiceName: tgt.Service,
		Clusters:    tgt.Clusters,
		GroupName:   tgt.GroupName,
		HealthyOnly: true,
	})
	if err != nil {
		logx.Errorf("[Nacos resolver] initial SelectInstances failed service=%s group=%s namespace=%s err=%v",
			tgt.Service, tgt.GroupName, tgt.NamespaceID, err)
	} else {
		endpoints := make([]string, 0, len(instances))
		for _, inst := range instances {
			if inst.Metadata != nil && inst.Metadata["gRPC_port"] != "" {
				endpoints = append(endpoints, fmt.Sprintf("%s:%s", inst.Ip, inst.Metadata["gRPC_port"]))
			} else {
				endpoints = append(endpoints, fmt.Sprintf("%s:%d", inst.Ip, inst.Port))
			}
		}
		logx.Infof("[Nacos resolver] initial SelectInstances ok service=%s group=%s namespace=%s instances=%d endpoints=%v",
			tgt.Service, tgt.GroupName, tgt.NamespaceID, len(instances), endpoints)
		if len(endpoints) > 0 {
			go func() {
				pipe <- endpoints
			}()
		}
	}

	go func() {
		logx.Infof("[Nacos resolver] Subscribe start service=%s group=%s namespace=%s clusters=%v",
			tgt.Service, tgt.GroupName, tgt.NamespaceID, tgt.Clusters)
		err := cli.Subscribe(&vo.SubscribeParam{
			ServiceName:       tgt.Service,
			Clusters:          tgt.Clusters,
			GroupName:         tgt.GroupName,
			SubscribeCallback: newWatcher(ctx, cancel, pipe).CallBackHandle, // required
		})
		if err != nil {
			logx.Errorf("[Nacos resolver] Subscribe failed service=%s group=%s namespace=%s err=%v",
				tgt.Service, tgt.GroupName, tgt.NamespaceID, err)
			return
		}
		logx.Infof("[Nacos resolver] Subscribe returned without error service=%s group=%s namespace=%s",
			tgt.Service, tgt.GroupName, tgt.NamespaceID)
	}()

	go populateEndpoints(ctx, conn, pipe)
	logx.Infof("[Nacos resolver] populateEndpoints goroutine started service=%s group=%s namespace=%s",
		tgt.Service, tgt.GroupName, tgt.NamespaceID)

	return &resolvr{cancelFunc: cancel}, nil
}

// Scheme returns the scheme supported by this resolver.
// Scheme is defined at https://github.com/grpc/grpc/blob/master/doc/naming.md.
func (b *builder) Scheme() string {
	return schemeName
}
