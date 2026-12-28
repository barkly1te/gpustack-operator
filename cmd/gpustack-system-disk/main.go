// Command gpustack-system-disk moves verified deltas for a trusted runtime.
// Its root is private administrative storage. Do not expose this command to
// instances, and never accept identity, measurements or version IDs from them.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"gpustack.ai/gpustack/pkg/worker/systemdisk"
)

func run(args []string) error {
	if len(args) != 3 {
		return errors.New("expected save ROOT VERSION_JSON or open ROOT REQUEST_JSON")
	}
	s := systemdisk.Store{Root: args[1]}
	switch args[0] {
	case "save":
		var v systemdisk.Version
		if err := json.Unmarshal([]byte(args[2]), &v); err != nil {
			return err
		}
		ref, err := s.Save(v, os.Stdin)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(os.Stdout, ref)
		return err
	case "open":
		var req struct {
			systemdisk.Target
			Version string
		}
		if err := json.Unmarshal([]byte(args[2]), &req); err != nil {
			return err
		}
		f, _, err := s.Open(req.Target, req.Version)
		if err != nil {
			return err
		}
		_, err = io.Copy(os.Stdout, f)
		return errors.Join(err, f.Close())
	default:
		return errors.New("expected save or open")
	}
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
