// Command manageit-csi runs the CSI driver for ManageIT Cloud volumes. The
// controller talks to the API; the node plugin only to its own machine.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/manageit-org/manageit-kubernetes/internal/cloud"
	"github.com/manageit-org/manageit-kubernetes/internal/csi"
	"k8s.io/klog/v2"
)

func main() {
	klog.InitFlags(nil)
	if err := run(); err != nil {
		klog.ErrorS(err, "stopping")
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}
}

func run() error {
	mode := flag.String("mode", "", "controller or node")
	endpoint := flag.String("endpoint", "unix:///csi/csi.sock", "CSI endpoint")
	maxVolumes := flag.Int("max-volumes-per-node", csi.DefaultMaxVolumes, "volumes a node takes (node mode)")
	uuidFile := flag.String("system-uuid-file", "/sys/class/dmi/id/product_uuid", "file with the machine's system UUID (node mode)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var opts csi.Options
	switch *mode {
	case "controller":
		cfg, err := cloud.ConfigFromEnv()
		if err != nil {
			return err
		}
		cfg.UserAgent = "manageit-csi/" + csi.Version
		access, err := cloud.New(cfg)
		if err != nil {
			return err
		}
		verify, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		if err := access.Verify(verify); err != nil {
			return err
		}
		opts.Cloud = access
	case "node":
		id, err := csi.SystemUUID(*uuidFile)
		if err != nil {
			return err
		}
		opts.Node = &csi.NodeOptions{ID: id, MaxVolumes: *maxVolumes}
	default:
		return errors.New("--mode must be controller or node")
	}

	driver, err := csi.New(opts)
	if err != nil {
		return err
	}
	listener, err := csi.Listen(ctx, *endpoint)
	if err != nil {
		return fmt.Errorf("listening: %w", err)
	}
	klog.InfoS("serving", "driver", csi.DriverName, "version", csi.Version, "mode", *mode, "endpoint", *endpoint, "pid", os.Getpid())
	return driver.Serve(ctx, listener)
}
