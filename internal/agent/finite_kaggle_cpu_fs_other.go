//go:build !darwin && !linux

package agent

import "errors"

func kaggleFilesystemAvailable(string) (int64, error) {
	return 0, errors.New("Kaggle CPU filesystem checks unsupported on this target")
}
