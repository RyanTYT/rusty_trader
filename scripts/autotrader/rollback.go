package main

import (
	"fmt"
	"path/filepath"
	"strings"
)

func (a *App) cmdRollback(args []string) error {
	if onlyHelp(args) || helpRequested(args) {
		printRollbackHelp()
		return nil
	}

	consoleValue, err := envBool01("HOTPATH_CONSOLE")
	if err != nil {
		return err
	}

	platformValue := envDefault("DEPLOY_PLATFORM", "0")
	if platformValue != "0" && platformValue != "1" {
		return fmt.Errorf("DEPLOY_PLATFORM must be 0 or 1")
	}

	var tag string
	console := consoleValue == "1"
	platform := platformValue == "1"
	usePrevious := false
	dryRun := false

	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--tag":
			value, err := needValue(args, i, "--tag")
			if err != nil {
				return err
			}
			tag = value
			usePrevious = false
			i++
		case "--previous":
			usePrevious = true
			tag = ""
		case "--with-console":
			console = true
		case "--without-console":
			console = false
		case "--with-platform":
			platform = true
		case "--without-platform":
			platform = false
		case "--dry-run":
			dryRun = true
		default:
			if len(args[i]) > 0 && args[i][0] == '-' {
				return unknownOption(args[i])
			}
			return unexpected(args[i])
		}
	}

	if tag == "" {
		usePrevious = true
	}

	sshKey, err := findSSHKey()
	if err != nil {
		return err
	}
	sshTarget := envDefault("SSH_TARGET", "trader@10.10.10.13")
	remoteDir := envDefault("REMOTE_DIR", "/opt/autotrader")
	remote := &Remote{Target: sshTarget, Key: sshKey}

	sharedEnv := filepath.Join(remoteDir, "shared", ".env")
	preflight := "set -e\n" +
		"test -d " + shellQuote(filepath.Join(remoteDir, "releases")) + "\n" +
		"test -f " + shellQuote(sharedEnv)
	if err := remote.Run(preflight); err != nil {
		return fmt.Errorf("prod preflight failed: %w", err)
	}

	currentLink, _ := remote.Output("readlink " + shellQuote(filepath.Join(remoteDir, "current")) + " 2>/dev/null || true")
	currentTag := ""
	if link := strings.TrimSpace(currentLink); link != "" {
		currentTag = filepath.Base(link)
	}

	if usePrevious {
		out, err := remote.Output("ls -1 " + shellQuote(filepath.Join(remoteDir, "releases")) + " | sort")
		if err != nil {
			return err
		}
		releases := splitLines(out)
		if len(releases) == 0 {
			return fmt.Errorf("no releases found on prod")
		}
		candidate := ""
		for i := len(releases) - 1; i >= 0; i-- {
			if releases[i] != currentTag {
				candidate = releases[i]
				break
			}
		}
		if candidate == "" {
			return fmt.Errorf("no previous release available; current is %s", currentTag)
		}
		tag = candidate
	}

	if tag == currentTag {
		return fmt.Errorf("release %s is already current", tag)
	}

	remoteRun := func(command string) error {
		if dryRun {
			fmt.Printf("DRY-RUN remote: %s\n", command)
			return nil
		}
		return remote.Run(command)
	}

	if err := remote.Run("test -d " + shellQuote(filepath.Join(remoteDir, "releases", tag))); err != nil {
		return fmt.Errorf("release %s not found on prod", tag)
	}

	if remote.Test("test -f " + shellQuote(sharedEnv)) {
		if err := remoteRun("cp -p " + shellQuote(sharedEnv) + " " + shellQuote(sharedEnv+".bak.rollback-"+tag)); err != nil {
			return err
		}
	}

	updateEnv := fmt.Sprintf(
		"if grep -q '^IMAGE_TAG=' %s; then sed -i 's/^IMAGE_TAG=.*/IMAGE_TAG=%s/' %s; else printf '\\nIMAGE_TAG=%%s\\n' %s >> %s; fi",
		shellQuote(sharedEnv), tag, shellQuote(sharedEnv), shellQuote(tag), shellQuote(sharedEnv),
	)
	if err := remoteRun(updateEnv); err != nil {
		return err
	}

	currentDir := filepath.Join(remoteDir, "current")
	if err := remoteRun("ln -sfn " + shellQuote("releases/"+tag) + " " + shellQuote(currentDir)); err != nil {
		return err
	}
	if err := remoteRun("sudo -n docker network inspect autotrader >/dev/null 2>&1 || sudo -n docker network create autotrader"); err != nil {
		return err
	}

	profile := ""
	if console {
		profile = "--profile console"
	}
	composeBase := "cd " + shellQuote(currentDir) + " && sudo -n docker compose --env-file " + shellQuote(sharedEnv)
	if err := remoteRun(composeBase + " -f compose/trading.yml " + profile + " up -d"); err != nil {
		return err
	}
	if !console {
		if err := remoteRun(composeBase + " -f compose/trading.yml --profile console stop hotpath-console >/dev/null 2>&1 || true"); err != nil {
			return err
		}
	}
	if platform {
		if err := remoteRun(composeBase + " -f compose/platform.yml up -d"); err != nil {
			return err
		}
	} else {
		if err := remoteRun(composeBase + " -f compose/platform.yml stop >/dev/null 2>&1 || true"); err != nil {
			return err
		}
	}
	if err := remoteRun(composeBase + " -f compose/monitoring.yml up -d"); err != nil {
		return err
	}

	fmt.Printf("Rolled back to %s on %s:%s\n", tag, sshTarget, currentDir)
	fmt.Printf("Console: %s\n", includedOrExcluded(console))
	fmt.Printf("Platform: %s\n", includedOrExcluded(platform))
	return nil
}
