package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type DeployOptions struct {
	Tag              string
	SkipBuild        bool
	Console          bool
	Platform         bool
	EnvFile          string
	IBCSource        string
	AlertmanagerPath string
	SyncEnv          bool
	SyncIBC          bool
	NoHealth         bool
	KeepImages       int
	PruneImages      string
	AllowDirty       bool
	DryRun           bool
}

func (a *App) cmdDeploy(args []string) error {
	if onlyHelp(args) || helpRequested(args) {
		printDeployHelp()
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
	keepValue := envDefault("KEEP_IMAGES", "2")
	keepImages, err := strconv.Atoi(keepValue)
	if err != nil {
		return fmt.Errorf("KEEP_IMAGES must be a positive integer")
	}

	opts := DeployOptions{
		Tag:         os.Getenv("TAG"),
		Console:     consoleValue == "1",
		Platform:    platformValue == "1",
		EnvFile:     envDefault("ENV_FILE", filepath.Join(a.Root, ".env")),
		IBCSource:   os.Getenv("IBC_CONFIG_SOURCE"),
		SyncEnv:     true,
		SyncIBC:     true,
		KeepImages:  keepImages,
		PruneImages: envDefault("PRUNE_IMAGES", "ask"),
		AllowDirty:  false,
		DryRun:      false,
	}

	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--tag":
			value, err := needValue(args, i, "--tag")
			if err != nil {
				return err
			}
			opts.Tag = value
			i++
		case "--skip-build":
			opts.SkipBuild = true
		case "--with-console":
			opts.Console = true
		case "--without-console":
			opts.Console = false
		case "--with-platform":
			opts.Platform = true
		case "--without-platform":
			opts.Platform = false
		case "--env-file":
			value, err := needValue(args, i, "--env-file")
			if err != nil {
				return err
			}
			opts.EnvFile = value
			i++
		case "--ibc-config":
			value, err := needValue(args, i, "--ibc-config")
			if err != nil {
				return err
			}
			opts.IBCSource = value
			i++
		case "--alertmanager":
			value, err := needValue(args, i, "--alertmanager")
			if err != nil {
				return err
			}
			opts.AlertmanagerPath = value
			i++
		case "--no-sync-env":
			opts.SyncEnv = false
		case "--no-sync-ibc":
			opts.SyncIBC = false
		case "--no-health":
			opts.NoHealth = true
		case "--keep-images":
			value, err := needValue(args, i, "--keep-images")
			if err != nil {
				return err
			}
			keepImages, err := strconv.Atoi(value)
			if err != nil {
				return fmt.Errorf("--keep-images must be a positive integer")
			}
			opts.KeepImages = keepImages
			i++
		case "--prune-images":
			opts.PruneImages = "yes"
		case "--no-prune-images":
			opts.PruneImages = "no"
		case "--allow-dirty":
			opts.AllowDirty = true
		case "--dry-run":
			opts.DryRun = true
		default:
			if len(args[i]) > 0 && args[i][0] == '-' {
				return unknownOption(args[i])
			}
			return unexpected(args[i])
		}
	}

	if opts.KeepImages < 1 {
		return fmt.Errorf("KEEP_IMAGES must be a positive integer")
	}
	switch opts.PruneImages {
	case "ask", "yes", "no":
	default:
		return fmt.Errorf("PRUNE_IMAGES must be ask, yes, or no")
	}

	return a.runDeploy(opts)
}

func (a *App) runDeploy(opts DeployOptions) error {
	sshKey, err := findSSHKey()
	if err != nil {
		return err
	}
	sshTarget := envDefault("SSH_TARGET", "trader@10.10.10.13")
	remoteDir := envDefault("REMOTE_DIR", "/opt/autotrader")
	remote := &Remote{Target: sshTarget, Key: sshKey}

	docker, err := detectDocker()
	if err != nil {
		return err
	}

	tag := opts.Tag
	if tag == "" {
		generated, err := defaultTag()
		if err != nil {
			return err
		}
		tag = generated
	}
	bundle := filepath.Join(a.Root, ".releases", tag)

	if opts.SyncEnv && !fileExists(opts.EnvFile) {
		return fmt.Errorf("missing %s. Create it from .env.example, pass --env-file, or use --no-sync-env", opts.EnvFile)
	}

	ibcSource := opts.IBCSource
	if opts.SyncIBC && ibcSource == "" {
		value := stripQuotes(readEnvValue(opts.EnvFile, "IBC_CONFIG_PATH"))
		if value != "" {
			if filepath.IsAbs(value) {
				ibcSource = value
			} else {
				abs, err := filepath.Abs(filepath.Join(a.Root, "compose", value))
				if err != nil {
					return err
				}
				ibcSource = abs
			}
		} else {
			ibcSource = filepath.Join(a.Root, "infra", "ib-gateway", "IBCMacos-3.20.0", "config.ini")
		}
	}
	if opts.SyncIBC && !fileExists(ibcSource) {
		return fmt.Errorf("IB Gateway config not found: %s\nPass --ibc-config PATH or --no-sync-ibc", ibcSource)
	}
	if opts.AlertmanagerPath != "" && !fileExists(opts.AlertmanagerPath) {
		return fmt.Errorf("Alertmanager config not found: %s", opts.AlertmanagerPath)
	}

	preflight := "set -e\n" +
		"command -v rsync >/dev/null\n" +
		"command -v zstd >/dev/null\n" +
		"sudo -n docker info >/dev/null\n" +
		"sudo -n docker compose version >/dev/null\n" +
		"test -d " + shellQuote(remoteDir)
	if err := remote.Run(preflight); err != nil {
		return fmt.Errorf("prod preflight failed: %w", err)
	}

	if !opts.SkipBuild && opts.DryRun {
		fmt.Println("DRY-RUN: skipping release build; use --skip-build with an existing tag to inspect a real bundle.")
		opts.SkipBuild = true
	}

	if !opts.SkipBuild {
		if err := a.runRelease(ReleaseOptions{
			Tag:        tag,
			Console:    opts.Console,
			Platform:   opts.Platform,
			AllowDirty: opts.AllowDirty,
		}); err != nil {
			return err
		}
	} else if !dirExists(bundle) {
		return fmt.Errorf("release bundle not found: %s", bundle)
	}

	manifestPath := filepath.Join(bundle, "images.txt")
	manifest, err := os.ReadFile(manifestPath)
	if err != nil {
		return fmt.Errorf("missing image manifest: %s", manifestPath)
	}
	if opts.Console && !strings.Contains(string(manifest), "rusty_trader/hotpath-console:") {
		return fmt.Errorf("release %s has no hotpath-console image; rebuild without --without-console", tag)
	}

	var missing []string
	for _, line := range splitLines(string(manifest)) {
		fields := strings.Split(line, "\t")
		if len(fields) < 2 {
			continue
		}
		image, id := fields[0], fields[1]
		out, err := remote.Output("sudo -n docker image inspect --format '{{.Id}}' " + shellQuote(image) + " 2>/dev/null")
		remoteID := strings.TrimSpace(strings.ReplaceAll(out, "\r", ""))
		if err != nil || remoteID != id {
			missing = append(missing, image)
		}
	}

	if len(missing) > 0 {
		if opts.DryRun {
			fmt.Printf("DRY-RUN: would transfer %s\n", strings.Join(missing, " "))
		} else {
			fmt.Printf("Transferring %d image(s)...\n", len(missing))
			if err := transferImages(docker, remote, missing); err != nil {
				return err
			}
		}
	}

	remoteRelease := filepath.Join(remoteDir, "releases", tag)
	remoteRun := func(command string) error {
		if opts.DryRun {
			fmt.Printf("DRY-RUN remote: %s\n", command)
			return nil
		}
		return remote.Run(command)
	}

	if err := remoteRun("mkdir -p " + shellQuote(remoteRelease)); err != nil {
		return err
	}
	if err := remoteRun("mkdir -p " + shellQuote(filepath.Join(remoteDir, "shared", "ib-gateway"))); err != nil {
		return err
	}

	if opts.DryRun {
		fmt.Printf("DRY-RUN: rsync %s/ -> %s:%s/\n", bundle, sshTarget, remoteRelease)
	} else {
		if err := runInherit("rsync", "-az", "--delete", "-e", remote.RsyncSSH(), bundle+"/", sshTarget+":"+remoteRelease+"/"); err != nil {
			return err
		}
	}

	remoteAlertmanager := opts.AlertmanagerPath != ""
	if !remoteAlertmanager {
		remoteAlertmanager = remote.Test("test -f " + shellQuote(filepath.Join(remoteDir, "shared", "alertmanager.yml")))
	}

	sharedEnv := filepath.Join(remoteDir, "shared", ".env")
	if opts.SyncEnv {
		tmp, err := os.CreateTemp("", "autotrader-env-*")
		if err != nil {
			return err
		}
		tmpName := tmp.Name()
		defer os.Remove(tmpName)
		if err := os.Chmod(tmpName, 0o600); err != nil {
			tmp.Close()
			return err
		}

		data, err := os.ReadFile(opts.EnvFile)
		if err != nil {
			tmp.Close()
			return err
		}
		var filtered strings.Builder
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "IMAGE_TAG=") ||
				strings.HasPrefix(line, "IBC_CONFIG_PATH=") ||
				strings.HasPrefix(line, "ALERTMANAGER_CONFIG=") {
				continue
			}
			filtered.WriteString(line)
			filtered.WriteString("\n")
		}
		fmt.Fprintf(&filtered, "\nIMAGE_TAG=%s\n", tag)
		fmt.Fprintf(&filtered, "IBC_CONFIG_PATH=%s\n", filepath.Join(remoteDir, "shared", "ib-gateway", "config.ini"))
		if remoteAlertmanager {
			fmt.Fprintf(&filtered, "ALERTMANAGER_CONFIG=%s\n", filepath.Join(remoteDir, "shared", "alertmanager.yml"))
		}
		if _, err := tmp.WriteString(filtered.String()); err != nil {
			tmp.Close()
			return err
		}
		if err := tmp.Close(); err != nil {
			return err
		}

		if remote.Test("test -f " + shellQuote(sharedEnv)) {
			if err := remoteRun("cp -p " + shellQuote(sharedEnv) + " " + shellQuote(sharedEnv+".bak."+tag)); err != nil {
				return err
			}
		}
		if opts.DryRun {
			fmt.Printf("DRY-RUN: would copy transformed %s -> %s\n", opts.EnvFile, sharedEnv)
		} else {
			if err := runInherit("rsync", "-a", "--chmod=F600", "-e", remote.RsyncSSH(), tmpName, sshTarget+":"+sharedEnv); err != nil {
				return err
			}
		}
	}

	remoteIBC := filepath.Join(remoteDir, "shared", "ib-gateway", "config.ini")
	if opts.SyncIBC {
		if remote.Test("test -f " + shellQuote(remoteIBC)) {
			if err := remoteRun("cp -p " + shellQuote(remoteIBC) + " " + shellQuote(remoteIBC+".bak."+tag)); err != nil {
				return err
			}
		}
		if opts.DryRun {
			fmt.Printf("DRY-RUN: would copy %s -> %s\n", ibcSource, remoteIBC)
		} else {
			if err := runInherit("rsync", "-a", "--chmod=F600", "-e", remote.RsyncSSH(), ibcSource, sshTarget+":"+remoteIBC); err != nil {
				return err
			}
		}
	}

	remoteAlertmanagerPath := filepath.Join(remoteDir, "shared", "alertmanager.yml")
	if opts.AlertmanagerPath != "" {
		if remote.Test("test -f " + shellQuote(remoteAlertmanagerPath)) {
			if err := remoteRun("cp -p " + shellQuote(remoteAlertmanagerPath) + " " + shellQuote(remoteAlertmanagerPath+".bak."+tag)); err != nil {
				return err
			}
		}
		if opts.DryRun {
			fmt.Printf("DRY-RUN: would copy %s -> %s\n", opts.AlertmanagerPath, remoteAlertmanagerPath)
		} else {
			if err := runInherit("rsync", "-a", "--chmod=F600", "-e", remote.RsyncSSH(), opts.AlertmanagerPath, sshTarget+":"+remoteAlertmanagerPath); err != nil {
				return err
			}
		}
	}

	currentDir := filepath.Join(remoteDir, "current")
	if err := remoteRun("ln -sfn " + shellQuote("releases/"+tag) + " " + shellQuote(currentDir)); err != nil {
		return err
	}
	if err := remoteRun("sudo -n docker network inspect autotrader >/dev/null 2>&1 || sudo -n docker network create autotrader"); err != nil {
		return err
	}

	profile := ""
	if opts.Console {
		profile = "--profile console"
	}
	composeBase := "cd " + shellQuote(currentDir) + " && sudo -n docker compose --env-file " + shellQuote(sharedEnv)
	if err := remoteRun(composeBase + " -f compose/trading.yml " + profile + " up -d"); err != nil {
		return err
	}
	if !opts.Console {
		if err := remoteRun(composeBase + " -f compose/trading.yml --profile console stop hotpath-console >/dev/null 2>&1 || true"); err != nil {
			return err
		}
	}
	if opts.Platform {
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

	if opts.DryRun {
		fmt.Printf("DRY-RUN complete for %s; no prod changes.\n", tag)
		fmt.Printf("Console: %s\n", includedOrExcluded(opts.Console))
		fmt.Printf("Platform: %s\n", includedOrExcluded(opts.Platform))
		return nil
	}

	healthOK := false
	if !opts.NoHealth {
		if remote.Test("command -v curl >/dev/null 2>&1") {
			if opts.Platform {
				fmt.Println("Waiting for trading and backend health...")
			} else {
				fmt.Println("Waiting for trading health...")
			}
			for i := 0; i < 36; i++ {
				tradingOK := remote.Test("curl -fsS --max-time 3 http://127.0.0.1:8000/check-health >/dev/null 2>&1")
				backendOK := true
				if opts.Platform {
					backendOK = remote.Test("curl -fsS --max-time 3 http://127.0.0.1:3000/check-health >/dev/null 2>&1")
				}
				if tradingOK && backendOK {
					fmt.Println("Health checks passed.")
					healthOK = true
					break
				}
				time.Sleep(5 * time.Second)
			}
			if !healthOK {
				fmt.Fprintln(os.Stderr, "Health checks did not pass within 180s. Inspect with:")
				fmt.Fprintf(os.Stderr, "  ssh -i %s %s 'cd %s && sudo -n docker compose --env-file %s -f compose/trading.yml ps'\n",
					sshKey, sshTarget, currentDir, sharedEnv)
			}
		} else {
			fmt.Println("curl not found on prod; skipping HTTP health checks.")
			healthOK = true
		}
	}

	if opts.NoHealth || healthOK {
		pruneImages(
			func() (string, error) {
				return remote.Output("sudo -n docker image ls --format '{{.Repository}}:{{.Tag}}'")
			},
			func(image string) bool {
				return remote.RunQuiet("sudo -n docker image rm " + shellQuote(image))
			},
			opts.KeepImages,
			opts.PruneImages,
			opts.DryRun,
		)
	} else {
		fmt.Println("Health checks did not pass; keeping old images for rollback.")
	}

	fmt.Printf("Deployed %s to %s:%s\n", tag, sshTarget, currentDir)
	fmt.Printf("Console: %s\n", includedOrExcluded(opts.Console))
	fmt.Printf("Platform: %s\n", includedOrExcluded(opts.Platform))
	return nil
}

func transferImages(docker *Docker, remote *Remote, images []string) error {
	saveArgs := append([]string{"save"}, images...)
	save := docker.command(nil, saveArgs...)
	save.Stderr = os.Stderr

	saveOut, err := save.StdoutPipe()
	if err != nil {
		return err
	}

	compress := exec.Command("zstd", "-T0")
	compress.Stdin = saveOut
	compress.Stderr = os.Stderr

	compressOut, err := compress.StdoutPipe()
	if err != nil {
		return err
	}

	load := exec.Command("ssh", remote.sshArgs("zstd -d | sudo -n docker load")...)
	load.Stdin = compressOut
	load.Stdout = os.Stdout
	load.Stderr = os.Stderr

	if err := load.Start(); err != nil {
		return err
	}
	if err := compress.Start(); err != nil {
		return err
	}
	if err := save.Start(); err != nil {
		return err
	}
	if err := save.Wait(); err != nil {
		return err
	}
	if err := compress.Wait(); err != nil {
		return err
	}
	return load.Wait()
}
