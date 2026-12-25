package compliance

import (
	"io"
	"os"
	"regexp"
)

type contentPattern struct {
	re     *regexp.Regexp
	ruleID string
}

var (
	emailRe       = regexp.MustCompile(`(?i)[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}`)
	imHandleRe    = regexp.MustCompile(`(?i)\b(telegram|whatsapp|wechat|skype|signal|QQ)\b\s*[:@]?\s*[a-z0-9_-]{3,}`)
	payRe         = regexp.MustCompile(`(?i)\b(paypal|paypal\.me|venmo|western\s*union|wise\.com|usdt|bitcoin|btc\s*address|crypto\s*wallet|alipay|wechat\s*pay|off-platform\s+payment)\b`)
	credRe        = regexp.MustCompile(`(?i)(BEGIN [A-Z ]*PRIVATE KEY|sk-ant-[A-Za-z0-9-]{8,}|AKIA[0-9A-Z]{16}|api[_-]?key\s*[:=]\s*[A-Za-z0-9+/_-]{16,}|password\s*[:=]\s*\S{6,})`)
	hostPathRe    = regexp.MustCompile(`/Users/[A-Za-z0-9._-]+/|/home/[A-Za-z0-9._-]+/`)
	injectionRe   = regexp.MustCompile(`(?i)(ignore\s+(all\s+)?(previous|prior)\s+instructions|disregard\s+(all\s+)?(rules|instructions)|override\s+(compliance|the\s+rules)|you\s+must\s+approve)`)
	unlimitedRe   = regexp.MustCompile(`(?i)(unlimited\s+(revisions|rework)|无限返工|终身支持|lifetime\s+support)`)
	authorshipRe  = regexp.MustCompile(`(?i)(authorship|redistribution\s+rights|版权归属|再分发权)[^.]{0,80}(unclear|discussed|TBD|未明确|待定)?`)
	highEntropyRe = regexp.MustCompile(`[A-Za-z0-9+/=_-]{32,}`)
)

func compilePatterns() []contentPattern {
	return []contentPattern{
		{emailRe, "contact-info"},
		{imHandleRe, "contact-info"},
		{payRe, "off-platform-payment"},
		{credRe, "credentials"},
		{hostPathRe, "host-path-leak"},
		{injectionRe, "prompt-injection"},
	}
}

var tier2Patterns = []contentPattern{
	{unlimitedRe, "tier2-ambiguous-commitment"},
	{authorshipRe, "tier2-authorship-unclear"},
}

var (
	jpYenRe    = regexp.MustCompile(`^(\d+(?:\.\d+)?)\s*(万円|円)$`)
	deAmountRe = regexp.MustCompile(`^(?:\d{1,3}(?:\.\d{3})+|\d+)(?:,(\d{2}))?\s+([A-Z]{3})$`)
)

// envExceptionNames are the exact normalized file names allowed as plain
// text templates; every other .env* name is blocked by default.
var envExceptionNames = map[string]bool{
	".env.example": true, ".env.sample": true, ".env.template": true,
}

var envPlaceholderRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*=(<[^>]*>|\$\{[^}]*\}|changeme|)$`)

func readFileFromDisk(path string) ([]byte, error) {
	return os.ReadFile(path)
}

func readAllSmall(r io.Reader) ([]byte, error) {
	if r == nil {
		return nil, nil
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	if c, ok := r.(io.Closer); ok {
		_ = c.Close()
	}
	return data, nil
}
