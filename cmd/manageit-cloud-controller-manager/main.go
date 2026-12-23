// Command manageit-cloud-controller-manager runs the Kubernetes cloud
// controller manager for ManageIT Cloud: nodes and load balancers.
package main

import (
	"context"
	"os"
	"time"

	"github.com/manageit-org/manageit-kubernetes/internal/ccm"
	"github.com/manageit-org/manageit-kubernetes/internal/cloud"
	"k8s.io/apimachinery/pkg/util/wait"
	cloudprovider "k8s.io/cloud-provider"
	"k8s.io/cloud-provider/app"
	"k8s.io/cloud-provider/app/config"
	"k8s.io/cloud-provider/names"
	"k8s.io/cloud-provider/options"
	"k8s.io/component-base/cli"
	cliflag "k8s.io/component-base/cli/flag"
	_ "k8s.io/component-base/metrics/prometheus/clientgo"
	_ "k8s.io/component-base/metrics/prometheus/version"
	"k8s.io/klog/v2"
)

// version is set at build time.
var version = "dev"

func main() {
	ccmOptions, err := options.NewCloudControllerManagerOptions()
	if err != nil {
		klog.Fatalf("reading the options: %v", err)
	}
	ccmOptions.KubeCloudShared.CloudProvider.Name = ccm.ProviderName

	var opts ccm.Options
	flags := cliflag.NamedFlagSets{}
	ours := flags.FlagSet("manageit")
	ours.StringVar(&opts.DefaultPlan, "manageit-default-plan", "", "Load balancer plan of Services that name none. Empty takes the cheapest.")

	controllers := app.DefaultInitFuncConstructors
	// The network plugin routes pod traffic.
	delete(controllers, names.NodeRouteController)

	command := app.NewCloudControllerManagerCommand(ccmOptions, func(*config.CompletedConfig) cloudprovider.Interface {
		cfg, err := cloud.ConfigFromEnv()
		if err != nil {
			klog.Fatal(err)
		}
		cfg.UserAgent = "manageit-cloud-controller-manager/" + version
		access, err := cloud.New(cfg)
		if err != nil {
			klog.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := access.Verify(ctx); err != nil {
			klog.Fatal(err)
		}
		return ccm.New(access, opts)
	}, controllers, names.CCMControllerAliases(), flags, wait.NeverStop)

	os.Exit(cli.Run(command))
}
