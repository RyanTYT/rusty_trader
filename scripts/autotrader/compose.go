package main

import (
	"fmt"
	"os"
)

func envArgs(envFile string) []string {
	if fileExists(envFile) {
		return []string{"--env-file", envFile}
	}
	return nil
}

func composeCommand(d *Docker, extraEnv map[string]string, envFile string, profiles, files []string, sub ...string) error {
	args := []string{"compose"}
	args = append(args, envArgs(envFile)...)
	for _, profile := range profiles {
		args = append(args, "--profile", profile)
	}
	for _, file := range files {
		args = append(args, "-f", file)
	}
	args = append(args, sub...)
	return d.run(extraEnv, args...)
}

func stackFiles(stack string, includeBuild bool) ([]string, error) {
	switch stack {
	case "trading":
		if includeBuild {
			return []string{"compose/trading.yml", "compose/trading.build.yml"}, nil
		}
		return []string{"compose/trading.yml"}, nil
	case "platform":
		if includeBuild {
			return []string{"compose/platform.yml", "compose/platform.build.yml"}, nil
		}
		return []string{"compose/platform.yml"}, nil
	case "tests":
		return []string{"compose/tests.yml"}, nil
	case "monitoring":
		if includeBuild {
			return []string{"compose/monitoring.yml", "compose/monitoring.build.yml"}, nil
		}
		return []string{"compose/monitoring.yml"}, nil
	case "data":
		if includeBuild {
			return []string{"scripts/data_puller/docker-compose.yml", "scripts/data_puller/compose.build.yml"}, nil
		}
		return []string{"scripts/data_puller/docker-compose.yml"}, nil
	default:
		return nil, fmt.Errorf("unknown stack: %s", stack)
	}
}

func profileArgs(console bool) []string {
	if console {
		return []string{"console"}
	}
	return nil
}

func (a *App) buildStack(d *Docker, stack, service string, noCache bool, envFile string, console bool, extraEnv map[string]string) error {
	if stack == "monitoring" && service == "" {
		fmt.Println("Skipping monitoring: upstream images only (build a service, e.g. alert).")
		return nil
	}

	files, err := stackFiles(stack, true)
	if err != nil {
		return err
	}

	profiles := []string(nil)
	if stack == "trading" && console {
		profiles = profileArgs(true)
	}

	sub := []string{"build"}
	if noCache {
		sub = append(sub, "--no-cache")
	}
	if service != "" {
		sub = append(sub, service)
	}

	return composeCommand(d, extraEnv, envFile, profiles, files, sub...)
}

func (a *App) upStack(d *Docker, stack, service string, envFile string, console bool) error {
	switch stack {
	case "trading", "platform", "monitoring":
		if !d.Test("network", "inspect", "autotrader") {
			if err := d.run(nil, "network", "create", "autotrader"); err != nil {
				return err
			}
		}
	case "tests":
		if service == "" {
			service = "test-db"
		}
	case "data":
		if service == "" {
			service = "tws"
		}
	}

	files, err := stackFiles(stack, false)
	if err != nil {
		return err
	}

	profiles := []string(nil)
	if stack == "trading" && console {
		profiles = profileArgs(true)
	}

	sub := []string{"up", "-d"}
	if service != "" {
		sub = append(sub, service)
	}

	return composeCommand(d, nil, envFile, profiles, files, sub...)
}

func (a *App) downStack(d *Docker, stack, envFile string, console bool) error {
	files, err := stackFiles(stack, false)
	if err != nil {
		return err
	}

	var profiles []string
	if stack == "trading" && console {
		profiles = profileArgs(true)
	}

	return composeCommand(d, nil, envFile, profiles, files, "down")
}

func (a *App) cmdBuild(args []string) error {
	if onlyHelp(args) || helpRequested(args) {
		printBuildHelp()
		return nil
	}

	envFile := envDefault("ENV_FILE", ".env")
	var stack, service string
	noCache := false

	for _, arg := range args {
		switch arg {
		case "--no-cache":
			noCache = true
		default:
			if len(arg) > 0 && arg[0] == '-' {
				return unknownOption(arg)
			}
			if stack == "" {
				stack = arg
			} else if service == "" {
				service = arg
			} else {
				return unexpected(arg)
			}
		}
	}

	if stack == "" {
		printBuildHelp()
		return errUsage
	}

	docker, err := detectDocker()
	if err != nil {
		return err
	}
	console := consoleEnabled()

	switch stack {
	case "trading", "platform", "tests", "monitoring", "data":
		return a.buildStack(docker, stack, service, noCache, envFile, console, nil)
	case "all":
		if service != "" {
			return fmt.Errorf("no service allowed with 'all'")
		}
		for _, name := range []string{"trading", "platform", "tests", "data"} {
			if err := a.buildStack(docker, name, "", noCache, envFile, console, nil); err != nil {
				return err
			}
		}
		return a.buildStack(docker, "monitoring", "alert", noCache, envFile, console, nil)
	default:
		printBuildHelp()
		return errUsage
	}
}

func (a *App) cmdUp(args []string) error {
	if onlyHelp(args) || helpRequested(args) {
		printUpHelp()
		return nil
	}

	envFile := envDefault("ENV_FILE", ".env")
	var stack, service string
	for _, arg := range args {
		if len(arg) > 0 && arg[0] == '-' {
			return unknownOption(arg)
		}
		if stack == "" {
			stack = arg
		} else if service == "" {
			service = arg
		} else {
			return unexpected(arg)
		}
	}

	if stack == "" {
		printUpHelp()
		return errUsage
	}

	docker, err := detectDocker()
	if err != nil {
		return err
	}
	console := consoleEnabled()

	switch stack {
	case "trading", "platform", "monitoring", "tests", "data":
		return a.upStack(docker, stack, service, envFile, console)
	case "all":
		if service != "" {
			return fmt.Errorf("no service allowed with 'all'")
		}
		for _, name := range []string{"trading", "platform", "monitoring"} {
			if err := a.upStack(docker, name, "", envFile, console); err != nil {
				return err
			}
		}
		return nil
	default:
		printUpHelp()
		return errUsage
	}
}

func (a *App) cmdDown(args []string) error {
	if onlyHelp(args) || helpRequested(args) {
		printDownHelp()
		return nil
	}

	envFile := envDefault("ENV_FILE", ".env")
	var stack string
	for _, arg := range args {
		if len(arg) > 0 && arg[0] == '-' {
			return unknownOption(arg)
		}
		if stack == "" {
			stack = arg
		} else {
			return unexpected(arg)
		}
	}

	if stack == "" {
		printDownHelp()
		return errUsage
	}

	docker, err := detectDocker()
	if err != nil {
		return err
	}
	console := consoleEnabled()

	switch stack {
	case "trading", "platform", "monitoring", "tests", "data":
		return a.downStack(docker, stack, envFile, console)
	case "all":
		for _, name := range []string{"monitoring", "platform", "trading"} {
			if err := a.downStack(docker, name, envFile, console); err != nil {
				return err
			}
		}
		return nil
	default:
		printDownHelp()
		return errUsage
	}
}

func (a *App) cmdRebuild(args []string) error {
	if onlyHelp(args) || helpRequested(args) {
		printRebuildHelp()
		return nil
	}

	envFile := envDefault("ENV_FILE", ".env")
	var service string
	noCache := false
	for _, arg := range args {
		switch arg {
		case "--no-cache":
			noCache = true
		default:
			if len(arg) > 0 && arg[0] == '-' {
				return unknownOption(arg)
			}
			if service == "" {
				service = arg
			} else {
				return unexpected(arg)
			}
		}
	}

	if service == "" {
		printRebuildHelp()
		return errUsage
	}

	var stack string
	switch service {
	case "db", "trading-bot", "hotpath-console":
		stack = "trading"
	case "test-db", "test-trading-bot", "backtester", "optimizer":
		stack = "tests"
	case "backend", "llm_service", "scraper":
		stack = "platform"
	case "prometheus", "alertmanager", "alert", "grafana", "autoheal":
		stack = "monitoring"
	case "tws", "pull-1min":
		stack = "data"
	default:
		fmt.Fprintf(os.Stderr, "Unknown service: %s\n", service)
		printRebuildHelp()
		return errUsage
	}

	docker, err := detectDocker()
	if err != nil {
		return err
	}
	console := consoleEnabled()

	if (stack != "monitoring" || service == "alert") && service != "db" && service != "test-db" {
		if err := a.buildStack(docker, stack, service, noCache, envFile, console, nil); err != nil {
			return err
		}
	}
	return a.upStack(docker, stack, service, envFile, console)
}
