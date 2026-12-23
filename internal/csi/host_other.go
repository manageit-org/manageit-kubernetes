//go:build !linux

package csi

import "errors"

func newHost() (Host, error) {
	return nil, errors.New("the node service runs on Linux only")
}
