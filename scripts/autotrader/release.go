package main

import (
	"crypto/sha256"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const minFreeKB = int64(8 * 1024 * 1024)

type ReleaseOptions struct {
	Tag         string
	Console     bool
	Platform    bool
	AllowDirty  bool
	DryRun      bool
	ReuseLatest bool
}

type previousBundle struct {
	path    string
	modTime int64
}

func (a *App) cmdRelease(args []string) error {
	if onlyHelp(args) || helpRequested(args) {
		printReleaseHelp()
		return nil
	}

	consoleValue, err := envBool01("HOTPATH_CONSOLE")
	if err != nil {
		return err
	}
	opts := ReleaseOptions{
		Tag:     os.Getenv("TAG"),
		Console: consoleValue == "1",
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
		case "--with-console":
			opts.Console = true
		case "--without-console":
			opts.Console = false
		case "--with-platform":
			opts.Platform = true
		case "--without-platform":
			opts.Platform = false
		case "--allow-dirty":
			opts.AllowDirty = true
		case "--dry-run":
			opts.DryRun = true
		case "--reuse-latest":
			opts.ReuseLatest = true
		default:
			if len(args[i]) > 0 && args[i][0] == '-' {
				return unknownOption(args[i])
			}
			return unexpected(args[i])
		}
	}

	return a.runRelease(opts)
}

func (a *App) runRelease(opts ReleaseOptions) error {
	tag := opts.Tag
	if tag == "" {
		generated, err := defaultTag()
		if err != nil {
			return err
		}
		tag = generated
	}

	if !opts.AllowDirty {
		status, err := outputOf("git", "status", "--porcelain")
		if err != nil {
			return err
		}
		if strings.TrimSpace(status) != "" {
			return fmt.Errorf("working tree is dirty. Commit first or pass --allow-dirty.")
		}
	}

	docker, err := detectDocker()
	if err != nil {
		return err
	}

	freeKB, err := freeDiskKB(a.Root)
	if err != nil {
		return err
	}
	if freeKB < minFreeKB {
		if !opts.DryRun {
			fmt.Fprintf(os.Stderr, "Not enough free disk space: %d MiB available, 8 GiB required.\n", freeKB/1024)
			fmt.Fprintln(os.Stderr, "Free space first, for example:")
			fmt.Fprintln(os.Stderr, "  sudo docker builder prune -af")
			fmt.Fprintln(os.Stderr, "  sudo docker image prune -f")
			return errUsage
		}
		fmt.Fprintf(os.Stderr, "WARNING: only %d MiB free; a real release needs 8 GiB.\n", freeKB/1024)
	}

	bundle := filepath.Join(a.Root, ".releases", tag)
	previous := findPreviousBundles(a.Root)
	previousBundle := ""
	if len(previous) > 0 {
		previousBundle = previous[0].path
	}

	services := []string{"trading-bot"}
	if opts.Console {
		services = append(services, "hotpath-console")
	}
	services = append(services, "alert")
	if opts.Platform {
		services = append(services, "backend", "llm_service", "scraper")
	}

	var sourceLines []string
	var images []string
	var built []string
	var reused []string

	for _, service := range services {
		image := serviceImage(service, tag)
		hash, err := hashPaths(serviceInputs(service))
		if err != nil {
			return err
		}

		prevHash := ""
		prevImage := ""
		if line := findReusableLine(previous, service, hash); line != nil {
			prevHash = line[1]
			prevImage = line[2]
		}

		shouldReuse := false
		if prevHash == hash && prevImage != "" {
			shouldReuse = true
		} else if opts.ReuseLatest && previousBundle == "" {
			prevImage = serviceLatest(service)
			shouldReuse = true
		}

		if shouldReuse && docker.Test("image", "inspect", prevImage) {
			if opts.DryRun {
				fmt.Printf("REUSE  %s  <- %s\n", service, prevImage)
			} else {
				fmt.Printf("Reusing %s from %s\n", service, prevImage)
				if err := docker.run(nil, "tag", prevImage, image); err != nil {
					return err
				}
			}
			reused = append(reused, service)
		} else {
			if opts.DryRun {
				fmt.Printf("BUILD  %s  -> %s\n", service, image)
			} else {
				fmt.Printf("Building %s -> %s\n", service, image)
				if err := a.buildService(docker, service, tag, opts.Console); err != nil {
					return err
				}
				if !docker.Test("image", "inspect", image) {
					return fmt.Errorf("build did not produce %s; check IMAGE_TAG propagation", image)
				}
			}
			built = append(built, service)
		}

		sourceLines = append(sourceLines, fmt.Sprintf("%s\t%s\t%s", service, hash, image))
		images = append(images, image)
	}

	if opts.DryRun {
		fmt.Println("DRY-RUN: no images built and no bundle written.")
		return nil
	}

	if err := assembleBundle(a.Root, bundle, tag, sourceLines); err != nil {
		return err
	}

	var manifest strings.Builder
	for _, image := range images {
		id, err := docker.output("image", "inspect", "--format", "{{.Id}}", image)
		if err != nil {
			return err
		}
		fmt.Fprintf(&manifest, "%s\t%s\n", image, strings.TrimSpace(id))
	}
	if err := os.WriteFile(filepath.Join(bundle, "images.txt"), []byte(manifest.String()), 0o644); err != nil {
		return err
	}

	fmt.Printf("Release: %s\n", tag)
	fmt.Printf("Bundle:  %s\n", bundle)
	fmt.Printf("Built:   %s\n", joinedOrNone(built))
	fmt.Printf("Reused:  %s\n", joinedOrNone(reused))
	fmt.Printf("Console: %s\n", includedOrExcluded(opts.Console))
	fmt.Printf("Platform: %s\n", includedOrExcluded(opts.Platform))
	return nil
}

func defaultTag() (string, error) {
	stamp, err := outputOf("git", "show", "-s", "--format=%cd", "--date=format:%Y%m%d-%H%M", "HEAD")
	if err != nil {
		return "", err
	}
	short, err := outputOf("git", "rev-parse", "--short", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(stamp) + "-" + strings.TrimSpace(short), nil
}

func findPreviousBundles(root string) []previousBundle {
	releaseDir := filepath.Join(root, ".releases")
	entries, err := os.ReadDir(releaseDir)
	if err != nil {
		return nil
	}

	var bundles []previousBundle
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		path := filepath.Join(releaseDir, entry.Name())
		if !fileExists(filepath.Join(path, "sources.txt")) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		bundles = append(bundles, previousBundle{path: path, modTime: info.ModTime().UnixNano()})
	}

	sort.Slice(bundles, func(i, j int) bool {
		return bundles[i].modTime > bundles[j].modTime
	})
	return bundles
}

func findReusableLine(bundles []previousBundle, service, hash string) []string {
	for _, bundle := range bundles {
		data, err := os.ReadFile(filepath.Join(bundle.path, "sources.txt"))
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Split(line, "\t")
			if len(fields) >= 3 && fields[0] == service && fields[1] == hash {
				return fields
			}
		}
	}
	return nil
}

func hashPaths(paths []string) (string, error) {
	var files []string

	for _, path := range paths {
		info, err := os.Lstat(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return "", err
		}

		if !info.IsDir() {
			files = append(files, filepath.ToSlash(path))
			continue
		}

		err = filepath.WalkDir(path, func(current string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if current != path && skipComponent(entry.Name()) {
					return fs.SkipDir
				}
				return nil
			}
			if !entry.Type().IsRegular() {
				return nil
			}
			if skipFile(current) {
				return nil
			}
			files = append(files, filepath.ToSlash(current))
			return nil
		})
		if err != nil {
			return "", err
		}
	}

	sort.Strings(files)
	outer := sha256.New()
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			return "", err
		}
		sum := sha256.Sum256(data)
		fmt.Fprintf(outer, "%x  %s\n", sum, file)
	}
	return fmt.Sprintf("%x", outer.Sum(nil)), nil
}

func skipComponent(name string) bool {
	switch name {
	case "target", "node_modules", ".venv", "__pycache__", ".pytest_cache":
		return true
	default:
		return false
	}
}

func skipFile(path string) bool {
	if strings.HasSuffix(path, ".pyc") {
		return true
	}
	for _, part := range strings.Split(filepath.ToSlash(path), "/") {
		if skipComponent(part) {
			return true
		}
	}
	return false
}

func serviceInputs(service string) []string {
	switch service {
	case "trading-bot":
		return []string{
			".dockerignore",
			"trading/trading-app/Dockerfile",
			"trading/trading-app/entrypoint.sh",
			"trading/trading-app/Cargo.toml",
			"trading/trading-app/Cargo.lock",
			"trading/trading-app/crud_insertable",
			"trading/trading-app/crud_insertable_macro",
			"trading/trading-app/crud_models",
			"trading/trading-app/spmc-ring",
			"trading/trading-app/.sqlx",
			"trading/trading-app/migrations",
			"trading/trading-app/src",
			"infra/ib-gateway/ibgateway-stable-standalone-linux-x64.sh",
			"infra/ib-gateway/IBCLinux-3.24.2.zip",
		}
	case "hotpath-console":
		return []string{"api/hotpath-console/Dockerfile"}
	case "alert":
		return []string{"alert"}
	case "backend":
		return []string{
			"api/backend/Dockerfile",
			"api/backend/.dockerignore",
			"api/backend/Cargo.toml",
			"api/backend/Cargo.lock",
			"api/backend/src",
			"api/backend/.sqlx",
			"api/backend/crud_models",
			"api/backend/crud_insertable",
			"api/backend/.cargo",
		}
	case "llm_service":
		return []string{"ai/llm_service"}
	case "scraper":
		return []string{
			"ai/scraper/Dockerfile",
			"ai/scraper/Cargo.toml",
			"ai/scraper/Cargo.lock",
			"ai/scraper/src",
		}
	default:
		return nil
	}
}

func serviceImage(service, tag string) string {
	switch service {
	case "trading-bot":
		return "rusty_trader/trading-bot:" + tag
	case "hotpath-console":
		return "rusty_trader/hotpath-console:" + tag
	case "alert":
		return "rusty_trader/alert:" + tag
	case "backend":
		return "rusty_trader/backend:" + tag
	case "llm_service":
		return "rusty_trader/llm-service:" + tag
	case "scraper":
		return "rusty_trader/scraper:" + tag
	default:
		return ""
	}
}

func serviceLatest(service string) string {
	switch service {
	case "trading-bot":
		return "rusty_trader/trading-bot:latest"
	case "hotpath-console":
		return "rusty_trader/hotpath-console:latest"
	case "alert":
		return "rusty_trader/alert:latest"
	case "backend":
		return "rusty_trader/backend:latest"
	case "llm_service":
		return "rusty_trader/llm-service:latest"
	case "scraper":
		return "rusty_trader/scraper:latest"
	default:
		return ""
	}
}

func (a *App) buildService(docker *Docker, service, tag string, console bool) error {
	var stack, target string
	switch service {
	case "trading-bot":
		stack, target = "trading", "trading-bot"
	case "hotpath-console":
		stack, target = "trading", "hotpath-console"
	case "alert":
		stack, target = "monitoring", "alert"
	case "backend":
		stack, target = "platform", "backend"
	case "llm_service":
		stack, target = "platform", "llm_service"
	case "scraper":
		stack, target = "platform", "scraper"
	default:
		return fmt.Errorf("unknown service: %s", service)
	}

	consoleValue := "0"
	if console {
		consoleValue = "1"
	}
	extraEnv := map[string]string{
		"IMAGE_TAG":       tag,
		"HOTPATH_CONSOLE": consoleValue,
	}
	return a.buildStack(docker, stack, target, false, envDefault("ENV_FILE", ".env"), console, extraEnv)
}

func assembleBundle(root, bundle, tag string, sourceLines []string) error {
	for _, dir := range []string{
		filepath.Join(bundle, "compose"),
		filepath.Join(bundle, "infra"),
		filepath.Join(bundle, "infra", "alertmanager"),
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}

	composeFiles, err := filepath.Glob(filepath.Join(root, "compose", "*.yml"))
	if err != nil {
		return err
	}
	for _, file := range composeFiles {
		if err := copyFile(file, filepath.Join(bundle, "compose", filepath.Base(file))); err != nil {
			return err
		}
	}
	if err := copyFile(filepath.Join(root, "compose", "README.md"), filepath.Join(bundle, "compose", "README.md")); err != nil {
		return err
	}

	if err := copyTree(filepath.Join(root, "infra", "prometheus"), filepath.Join(bundle, "infra", "prometheus")); err != nil {
		return err
	}
	if err := copyTree(filepath.Join(root, "infra", "grafana"), filepath.Join(bundle, "infra", "grafana")); err != nil {
		return err
	}
	if err := copyFile(
		filepath.Join(root, "infra", "alertmanager", "alertmanager.example.yml"),
		filepath.Join(bundle, "infra", "alertmanager", "alertmanager.example.yml"),
	); err != nil {
		return err
	}

	if err := copyFile(filepath.Join(root, "README.md"), filepath.Join(bundle, "README.md")); err != nil {
		return err
	}

	if err := os.WriteFile(filepath.Join(bundle, "TAG"), []byte(tag+"\n"), 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(bundle, "sources.txt"), []byte(strings.Join(sourceLines, "\n")+"\n"), 0o644); err != nil {
		return err
	}
	return nil
}

func joinedOrNone(items []string) string {
	if len(items) == 0 {
		return "none"
	}
	return strings.Join(items, " ")
}

func includedOrExcluded(value bool) string {
	if value {
		return "included"
	}
	return "excluded"
}
