package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultNetmask = "255.255.255.255"
	platformDir    = "platforms"
)

type PlatformSource struct {
	Name string // Человекочитаемое имя (YouTube, Instagram и т.п.)
	Path string // Путь к файлу в platforms/
}

// Progress хранит информацию о ходе DNS‑резолва.
type Progress struct {
	Total      int
	Done       int
	LastErrors []string
	mu         sync.Mutex
}

func (p *Progress) IncDone() {
	p.mu.Lock()
	p.Done++
	p.mu.Unlock()
}

// AddError сохраняет только последние три сообщения об ошибках.
func (p *Progress) AddError(msg string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.LastErrors) >= 3 {
		p.LastErrors = p.LastErrors[1:]
	}
	p.LastErrors = append(p.LastErrors, msg)
}

func (p *Progress) Snapshot() (done, total int, last []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	done = p.Done
	total = p.Total
	last = append([]string(nil), p.LastErrors...)
	return
}

func main() {
	fmt.Println("DomainRouteGen (platform files → Keenetic routes)")

	platformFiles, customSources := selectSources()
	if len(platformFiles) == 0 && len(customSources) == 0 {
		fmt.Fprintln(os.Stderr, "Не выбрано ни одного источника доменов, выходим.")
		os.Exit(1)
	}

	gateway := askGateway()
	if gateway == "" {
		fmt.Fprintln(os.Stderr, "Не указан шлюз (gateway), выходим.")
		os.Exit(1)
	}

	domainSet := make(map[string]struct{})

	// Читаем доменные списки из локальной папки platforms.
	for _, path := range platformFiles {
		fmt.Printf("Загружаю список доменов из платформы %q...\n", path)
		domains, err := loadDomainsFromLocalFile(path, false)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Ошибка чтения платформы %s: %v\n", path, err)
			continue
		}
		for _, d := range domains {
			domainSet[d] = struct{}{}
		}
	}

	// Пользовательские источники: локальные файлы или raw‑URL.
	for _, src := range customSources {
		if strings.HasPrefix(src, "http://") || strings.HasPrefix(src, "https://") {
			fmt.Printf("Загружаю список доменов из URL %q...\n", src)
			domains, err := loadDomainsFromURL(src)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Ошибка загрузки URL %s: %v\n", src, err)
				continue
			}
			for _, d := range domains {
				domainSet[d] = struct{}{}
			}
		} else {
			// Локальный файл с доменами.
			fmt.Printf("Загружаю список доменов из файла %q...\n", src)
			domains, err := loadDomainsFromLocalFile(src, false)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Ошибка чтения файла %s: %v\n", src, err)
				continue
			}
			for _, d := range domains {
				domainSet[d] = struct{}{}
			}
		}
	}

	if len(domainSet) == 0 {
		fmt.Fprintln(os.Stderr, "Не удалось получить ни одного домена.")
		os.Exit(1)
	}

	fmt.Printf("Всего доменов (до дедупликации IP): %d\n", len(domainSet))

	ipSet := make(map[string]struct{})
	var mu sync.Mutex

	// Домены, которые не удалось разрешить (для записи в файл).
	var unresolved []string
	var unresolvedMu sync.Mutex

	prog := &Progress{Total: len(domainSet)}

	// Ограничим максимальное количество параллельных DNS‑запросов,
	// чтобы не перегружать DNS‑сервер, но при этом перебираем ВСЕ домены.
	const maxConcurrentLookups = 64
	sem := make(chan struct{}, maxConcurrentLookups)

	var wg sync.WaitGroup

	// Лоадер/спиннер прогресса.
	stopLoader := make(chan struct{})
	go func() {
		spinner := []rune{'|', '/', '-', '\\'}
		i := 0
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopLoader:
				// Финальный вывод прогресса.
				done, total, last := prog.Snapshot()
				if total == 0 {
					fmt.Print("\rРезолв доменов: 0/0 (0%)            \n")
				} else {
					fmt.Printf("\rРезолв доменов: %d/%d (100%%)            \n", done, total)
				}
				if len(last) > 0 {
					fmt.Println("Последние ошибки резолва (не более 3):")
					for _, msg := range last {
						fmt.Println("  ", msg)
					}
				}
				return
			case <-ticker.C:
				done, total, _ := prog.Snapshot()
				percent := 0
				if total > 0 {
					percent = done * 100 / total
				}
				ch := spinner[i%len(spinner)]
				i++
				fmt.Printf("\r%c Резолв доменов: %d/%d (%d%%)", ch, done, total, percent)
			}
		}
	}()

	for d := range domainSet {
		domain := d
		wg.Add(1)
		go func() {
			defer wg.Done()

			sem <- struct{}{}
			defer func() { <-sem }()

			ips, err := net.LookupIP(domain)
			if err != nil {
				// Сохраняем последние 3 ошибки для вывода и домен в общий список нерешённых.
				prog.AddError(fmt.Sprintf("Не удалось разрешить %s: %v", domain, err))
				unresolvedMu.Lock()
				unresolved = append(unresolved, domain)
				unresolvedMu.Unlock()
			} else if len(ips) > 0 {
				mu.Lock()
				for _, ip := range ips {
					if ip4 := ip.To4(); ip4 != nil {
						ipSet[ip4.String()] = struct{}{}
					}
				}
				mu.Unlock()
			} else {
				// Нет ошибок, но и нет IP — тоже считаем как нерешённый домен.
				unresolvedMu.Lock()
				unresolved = append(unresolved, domain)
				unresolvedMu.Unlock()
			}
			prog.IncDone()
		}()
	}

	wg.Wait()
	// Останавливаем лоадер.
	close(stopLoader)
	// Небольшая пауза, чтобы лоадер успел вывести финальную строку.
	time.Sleep(200 * time.Millisecond)

	// Если есть домены, которые не удалось разрешить, сохраним их в файл.
	if len(unresolved) > 0 {
		const unresolvedFile = "unresolved.txt"
		f, err := os.Create(unresolvedFile)
		if err == nil {
			w := bufio.NewWriter(f)
			for _, d := range unresolved {
				_, _ = w.WriteString(d + "\n")
			}
			w.Flush()
			f.Close()
			fmt.Printf("В файл %s записано доменов, которые не удалось разрешить: %d\n", unresolvedFile, len(unresolved))
		} else {
			fmt.Fprintf(os.Stderr, "Не удалось записать нерешённые домены в %s: %v\n", unresolvedFile, err)
		}
	}

	if len(ipSet) == 0 {
		fmt.Fprintln(os.Stderr, "Не удалось получить ни одного IPv4-адреса.")
		os.Exit(1)
	}

	// Открываем файл для записи маршрутов.
	outFileName := "route.txt"
	outFile, err := os.Create(outFileName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Не удалось создать файл %s: %v\n", outFileName, err)
		os.Exit(1)
	}
	defer outFile.Close()

	writer := bufio.NewWriter(outFile)
	defer writer.Flush()

	fmt.Printf("Найдено уникальных IPv4-адресов: %d\n", len(ipSet))
	fmt.Println()
	fmt.Println("Сгенерированные команды маршрутов для Keenetic (host-route, /32):")

	// Для стабильного вывода отсортируем IP.
	ipsSorted := make([]string, 0, len(ipSet))
	for ip := range ipSet {
		ipsSorted = append(ipsSorted, ip)
	}
	sort.Strings(ipsSorted)

	for _, ip := range ipsSorted {
		// Host route: MASK 255.255.255.255
		line := fmt.Sprintf("route ADD %s MASK %s %s", ip, defaultNetmask, gateway)
		fmt.Println(line)
		_, _ = writer.WriteString(line + "\n")
	}
}

// selectSources показывает список локальных платформ из папки platforms/
// и даёт выбрать их по номеру, а также опцию указать свои файлы/URL.
func selectSources() (platformFiles []string, customSources []string) {
	platforms, err := discoverPlatforms()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Ошибка чтения директории %s: %v\n", platformDir, err)
		return nil, nil
	}

	if len(platforms) == 0 {
		fmt.Fprintf(os.Stderr, "В директории %s не найдено ни одного файла платформ.\n", platformDir)
	} else {
		fmt.Println()
		fmt.Println("Выберите платформы из локальной папки platforms/:")
		for i, p := range platforms {
			fmt.Printf("%2d. %s (%s)\n", i+1, p.Name, filepath.Base(p.Path))
		}
	}

	fmt.Println()
	customOption := len(platforms) + 1
	fmt.Printf("%2d. Указать свои файлы/URL со списком доменов\n", customOption)
	fmt.Println()
	fmt.Printf("Введите номера через запятую (например: 1,3,%d): ", customOption)

	reader := bufio.NewReader(os.Stdin)
	line, err := reader.ReadString('\n')
	if err != nil {
		line = ""
	}
	line = strings.TrimSpace(line)
	if line == "" {
		return nil, nil
	}

	seenCustom := false

	for _, part := range strings.FieldsFunc(line, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == ';'
	}) {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Игнорирую некорректный номер %q\n", p)
			continue
		}
		if n >= 1 && n <= len(platforms) {
			platformFiles = append(platformFiles, platforms[n-1].Path)
		} else if n == customOption {
			seenCustom = true
		} else {
			fmt.Fprintf(os.Stderr, "Номер %d вне диапазона, игнорирую.\n", n)
		}
	}

	if seenCustom {
		customSources = askCustomSources()
	}

	return platformFiles, customSources
}

// askCustomSources запрашивает у пользователя один или несколько источников доменов.
// Это могут быть как локальные файлы, так и raw‑URL (http/https).
func askCustomSources() []string {
	fmt.Println()
	fmt.Println("Введите один или несколько путей/URL со списком доменов (через запятую или пробел).")
	fmt.Println("Примеры:")
	fmt.Println("  platforms/dns-youtube.txt")
	fmt.Println("  /полный/путь/к/файлу.txt")
	fmt.Println("  https://raw.githubusercontent.com/v2fly/domain-list-community/refs/heads/master/data/youtube")
	fmt.Print("Источники: ")

	reader := bufio.NewReader(os.Stdin)
	line, err := reader.ReadString('\n')
	if err != nil {
		line = ""
	}
	line = strings.TrimSpace(line)
	if line == "" {
		return nil
	}

	var sources []string
	for _, part := range strings.FieldsFunc(line, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == ';'
	}) {
		p := strings.TrimSpace(part)
		if p != "" {
			sources = append(sources, p)
		}
	}
	return sources
}

func askGateway() string {
	fmt.Println()
	fmt.Println("Введите IP-адрес шлюза (gateway) для маршрутов Keenetic, например 0.0.0.0")
	fmt.Print("Gateway: ")

	reader := bufio.NewReader(os.Stdin)
	line, err := reader.ReadString('\n')
	if err != nil {
		return ""
	}
	line = strings.TrimSpace(line)
	if line == "" {
		return ""
	}
	return line
}

// discoverPlatforms сканирует директорию platforms/ и возвращает список файлов‑платформ.
// Имя для отображения берётся из имени файла (обрезается префикс "dns-" и расширение).
func discoverPlatforms() ([]PlatformSource, error) {
	entries, err := os.ReadDir(platformDir)
	if err != nil {
		// Если директории нет – это не критическая ошибка, просто вернём пустой список.
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var platforms []PlatformSource
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		// Берём только .txt файлы, чтобы не тащить лишнее.
		if !strings.HasSuffix(strings.ToLower(name), ".txt") {
			continue
		}
		display := name
		if strings.HasPrefix(strings.ToLower(display), "dns-") {
			display = display[4:]
		}
		// Убираем расширение .txt
		display = strings.TrimSuffix(display, ".txt")
		if display == "" {
			display = name
		}
		// Первая буква заглавная, остальное как есть.
		if len(display) > 0 {
			display = strings.ToUpper(display[:1]) + display[1:]
		}

		platforms = append(platforms, PlatformSource{
			Name: display,
			Path: filepath.Join(platformDir, name),
		})
	}

	// Отсортируем по имени для стабильного и понятного списка.
	sort.Slice(platforms, func(i, j int) bool {
		return platforms[i].Name < platforms[j].Name
	})

	return platforms, nil
}

// loadDomainsFromURL загружает список доменов по произвольному raw‑URL.
// include: директивы в таком файле игнорируются.
func loadDomainsFromURL(rawURL string) ([]string, error) {
	resp, err := http.Get(rawURL)
	if err != nil {
		return nil, fmt.Errorf("http get %s: %w", rawURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("http get %s: status %s", rawURL, resp.Status)
	}

	return parseDomainList(resp.Body, false, nil)
}

// loadDomainsFromLocalFile загружает список доменов из локального файла.
// Если allowInclude = true, можно использовать формат domain-list-community с include:.
func loadDomainsFromLocalFile(path string, allowInclude bool) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	return parseDomainList(f, allowInclude, nil)
}

// parseDomainList парсит список доменов в формате domain-list-community.
// Если allowInclude = true, обрабатывает include: директивы через loadServiceDomains (здесь не используется).
func parseDomainList(r io.Reader, allowInclude bool, visited map[string]bool) ([]string, error) {
	scanner := bufio.NewScanner(r)
	var domains []string

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#") {
			continue
		}

		// include:another-list
		if strings.HasPrefix(line, "include:") {
			if !allowInclude {
				continue
			}
			// В этом проекте include: мы не используем,
			// поэтому сюда не попадаем (allowInclude=false).
			continue
		}

		// prefix: value  (domain:, full:, suffix:, keyword:, regexp: и т.п.)
		if strings.Contains(line, ":") && !strings.Contains(line, "://") {
			parts := strings.SplitN(line, ":", 2)
			if len(parts) == 2 {
				val := strings.TrimSpace(parts[1])
				if val == "" {
					continue
				}
				// regexp-паттерны для IP-роутинга не подойдут, пропустим.
				if strings.HasPrefix(line, "regexp:") {
					continue
				}
				// Берём первый "токен" как домен.
				fields := strings.Fields(val)
				if len(fields) > 0 && strings.Contains(fields[0], ".") {
					domains = append(domains, fields[0])
				}
				continue
			}
		}

		// Простая строка домена (без префиксов).
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		host := fields[0]
		if strings.Contains(host, ".") {
			domains = append(domains, host)
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan: %w", err)
	}

	return domains, nil
}
