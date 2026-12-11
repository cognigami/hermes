package main

import (
	"errors"
	"flag"
	"time"
)

type nativeLifetimes struct {
	stopAfter, terminateAfter, handoffAfter time.Duration
}

func registerNativeLifetimes(flags *flag.FlagSet) *nativeLifetimes {
	lifetimes := &nativeLifetimes{}
	flags.DurationVar(&lifetimes.stopAfter, "native-stop-after", 0, "future native assignment stop-new-units duration; supply all three native lifetime flags or omit all for defaults")
	flags.DurationVar(&lifetimes.terminateAfter, "native-terminate-after", 0, "future native assignment termination duration; native-stop-after <= native-terminate-after < native-handoff-after")
	flags.DurationVar(&lifetimes.handoffAfter, "native-handoff-after", 0, "future native assignment handoff duration; all explicit native lifetimes must be positive")
	return lifetimes
}

func (lifetimes *nativeLifetimes) validate(flags *flag.FlagSet) error {
	provided := 0
	flags.Visit(func(value *flag.Flag) {
		switch value.Name {
		case "native-stop-after", "native-terminate-after", "native-handoff-after":
			provided++
		}
	})
	if provided == 0 {
		return nil // Keep controller.Config's existing all-zero defaults.
	}
	if provided != 3 || lifetimes.stopAfter <= 0 || lifetimes.stopAfter > lifetimes.terminateAfter || lifetimes.terminateAfter >= lifetimes.handoffAfter {
		return errors.New("native lifetimes require all three flags, with positive native-stop-after <= native-terminate-after < native-handoff-after")
	}
	return nil
}
