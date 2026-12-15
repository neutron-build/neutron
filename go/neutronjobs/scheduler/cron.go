package scheduler

import (
	"fmt"
	"math/bits"
	"strings"
	"time"

	cron "github.com/robfig/cron/v3"
)

// Schedule yields the next occurrence strictly after t, or the zero time when
// there is none. robfig/cron's Schedule satisfies it, as can any calendar rule
// an application writes itself (last day of the month, the Nth weekday).
//
// The scheduler stores and compares occurrences as instants, so Next must be
// deterministic: two processes asking for the occurrence after the same t must
// get the same answer, or a shared Store cannot tell that they mean the same
// run.
type Schedule interface {
	Next(t time.Time) time.Time
}

// CronOption configures Cron.
type CronOption func(*cronConfig)

type cronConfig struct {
	loc *time.Location
}

// InLocation evaluates the schedule in loc, for a zone that comes from data
// (a user setting) rather than from the spec text. Cron refuses a spec that
// also names a zone with CRON_TZ= or TZ=, since one of the two would be
// silently ignored.
func InLocation(loc *time.Location) CronOption {
	return func(c *cronConfig) { c.loc = loc }
}

// searchYears bounds how far Next looks for a match. Eight years covers the
// longest gap between matches of any satisfiable pattern (29 February across
// a skipped century leap year); a pattern that finds nothing in that span
// never fires.
const searchYears = 8

// minCronEvery is the shortest "@every" a spec string may ask for.
const minCronEvery = time.Second

// Cron parses a five-field cron spec (minute, hour, day of month, month, day
// of week), a descriptor (@yearly, @annually, @monthly, @weekly, @daily,
// @midnight, @hourly) or "@every <duration>". Field parsing is robfig/cron's;
// the evaluation of the parsed fields is this package's own, so that daylight
// saving time follows Vixie cron rules:
//
//   - A pattern whose hour field names specific hours ("30 1 * * *",
//     "0 6 * * 0", "@daily") is matched on the zone's wall clock. A wall time
//     that a fall-back repeats fires once, at its first instant. A wall time
//     that a spring-forward skips fires once, at the first instant after the
//     jump (several skipped times coalesce into that one run).
//   - A pattern with a wildcard hour ("*/15 * * * *", "@hourly") steps through
//     elapsed time: the repeated hour fires again and the skipped hour
//     produces nothing.
//
// When both day of month and day of week are restricted, a day matching
// either fires. A field counts as unrestricted when it allows every value
// ("*", or a range or list covering the whole field).
//
// Times are evaluated in time.Local (which honours $TZ) unless the spec
// starts with CRON_TZ=<IANA zone> (or TZ=) or InLocation is given. An unknown
// zone is an error. The zone database must be available at run time: minimal
// images need tzdata installed, or a blank import of time/tzdata.
//
// "@every d" is Every(d) and ignores the zone; d must be at least one second
// (robfig/cron's own parser silently raised anything shorter to one second).
// For a shorter period in process, call Every directly. A spec that can
// never fire (for example 30 February) is an error.
func Cron(spec string, opts ...CronOption) (Schedule, error) {
	var cfg cronConfig
	for _, o := range opts {
		o(&cfg)
	}

	body := strings.TrimSpace(spec)
	loc := time.Local
	if strings.HasPrefix(body, "CRON_TZ=") || strings.HasPrefix(body, "TZ=") {
		if cfg.loc != nil {
			return nil, fmt.Errorf("scheduler: cron %q names a zone and InLocation was also given; use one", spec)
		}
		eq := strings.IndexByte(body, '=')
		end := strings.IndexAny(body, " \t")
		if end < 0 {
			return nil, fmt.Errorf("scheduler: cron %q has a zone but no schedule", spec)
		}
		name := body[eq+1 : end]
		zone, err := time.LoadLocation(name)
		if err != nil {
			return nil, fmt.Errorf("scheduler: cron %q: unknown time zone %q: %w", spec, name, err)
		}
		loc = zone
		body = strings.TrimSpace(body[end:])
	}
	if cfg.loc != nil {
		loc = cfg.loc
	}

	if rest, ok := strings.CutPrefix(body, "@every"); ok && (rest == "" || rest[0] == ' ' || rest[0] == '\t') {
		d, err := time.ParseDuration(strings.TrimSpace(rest))
		if err != nil {
			return nil, fmt.Errorf("scheduler: cron %q: %w", spec, err)
		}
		if d < minCronEvery {
			return nil, fmt.Errorf("scheduler: cron %q: @every needs a duration of at least %v", spec, minCronEvery)
		}
		return Every(d), nil
	}

	parsed, err := cron.ParseStandard(body)
	if err != nil {
		return nil, fmt.Errorf("scheduler: parse cron %q: %w", spec, err)
	}
	fields, ok := parsed.(*cron.SpecSchedule)
	if !ok {
		return nil, fmt.Errorf("scheduler: parse cron %q: unsupported schedule type %T", spec, parsed)
	}
	c := newCronSchedule(spec, fields, loc)
	probe := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	if c.Next(probe).IsZero() {
		return nil, fmt.Errorf("scheduler: cron %q never matches a real date", spec)
	}
	return c, nil
}

// MustCron is Cron for specs fixed in source; it panics on an invalid spec.
func MustCron(spec string, opts ...CronOption) Schedule {
	s, err := Cron(spec, opts...)
	if err != nil {
		panic(err)
	}
	return s
}

// Every returns a schedule that fires every d of elapsed time, with no regard
// for zones or DST. Occurrences are aligned to the Unix epoch (every multiple
// of d since 1970-01-01T00:00:00Z), so every process computes the same
// instants and a shared Store can deduplicate them; Every(time.Hour) fires on
// the hour in UTC. It panics if d is not positive.
func Every(d time.Duration) Schedule {
	if d <= 0 {
		panic(fmt.Sprintf("scheduler: Every(%v): duration must be positive", d))
	}
	return every{d: d}
}

type every struct{ d time.Duration }

func (e every) Next(t time.Time) time.Time {
	n, d := t.UnixNano(), int64(e.d)
	q := n / d
	if n%d < 0 {
		q-- // floor division for instants before 1970
	}
	return time.Unix(0, (q+1)*d).In(t.Location())
}

func (e every) String() string { return "@every " + e.d.String() }

// cronSchedule evaluates robfig's parsed bit fields with Vixie DST rules.
// Occurrences fall on whole minutes: the five-field form has no seconds.
type cronSchedule struct {
	spec     string
	loc      *time.Location
	minute   uint64 // bits 0-59
	hour     uint64 // bits 0-23
	dom      uint64 // bits 1-31
	month    uint64 // bits 1-12
	dow      uint64 // bits 0-6
	domStar  bool
	dowStar  bool
	anyHour  bool
	hours    []int
	minutes  []int
	lastHour int
	lastMin  int
}

// robfig marks a "*" field with bit 63; this package decides "unrestricted"
// from the values a field allows instead, as the TypeScript scheduler does.
const fieldBits = ^uint64(1 << 63)

func newCronSchedule(spec string, f *cron.SpecSchedule, loc *time.Location) *cronSchedule {
	c := &cronSchedule{
		spec:   spec,
		loc:    loc,
		minute: f.Minute & fieldBits,
		hour:   f.Hour & fieldBits,
		dom:    f.Dom & fieldBits,
		month:  f.Month & fieldBits,
		dow:    f.Dow & fieldBits,
	}
	c.domStar = c.dom&rangeBits(1, 31) == rangeBits(1, 31)
	c.dowStar = c.dow&rangeBits(0, 6) == rangeBits(0, 6)
	c.anyHour = c.hour&rangeBits(0, 23) == rangeBits(0, 23)
	c.hours = setBits(c.hour, 23)
	c.minutes = setBits(c.minute, 59)
	c.lastHour = c.hours[len(c.hours)-1]
	c.lastMin = c.minutes[len(c.minutes)-1]
	return c
}

func (c *cronSchedule) String() string { return c.spec }

func rangeBits(lo, hi int) uint64 {
	var b uint64
	for i := lo; i <= hi; i++ {
		b |= 1 << uint(i)
	}
	return b
}

func setBits(mask uint64, max int) []int {
	var out []int
	for i := 0; i <= max; i++ {
		if mask&(1<<uint(i)) != 0 {
			out = append(out, i)
		}
	}
	return out
}

// dayMatches reports whether a civil date fires. Both day fields restricted
// means either may match (Vixie); otherwise both must.
func (c *cronSchedule) dayMatches(y int, m time.Month, d int) bool {
	if c.month&(1<<uint(m)) == 0 {
		return false
	}
	wd := time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Weekday()
	domOK := c.dom&(1<<uint(d)) != 0
	dowOK := c.dow&(1<<uint(wd)) != 0
	if c.domStar || c.dowStar {
		return domOK && dowOK
	}
	return domOK || dowOK
}

// Next implements Schedule.
func (c *cronSchedule) Next(t time.Time) time.Time {
	if c.anyHour {
		return c.nextElapsed(t)
	}
	return c.nextWallClock(t)
}

// nextWallClock walks civil dates and, on a matching date, the named hours
// and minutes in wall-clock order. resolveWall maps a wall time to its first
// instant, or to the jump for a skipped time; that mapping never decreases,
// so the first candidate after t is the earliest occurrence after t.
func (c *cronSchedule) nextWallClock(t time.Time) time.Time {
	lt := t.In(c.loc)
	// Start one civil day early: a skipped wall time of the previous date
	// resolves forward, so it is the only way an earlier date could matter.
	day := time.Date(lt.Year(), lt.Month(), lt.Day()-1, 0, 0, 0, 0, time.UTC)
	limit := day.AddDate(searchYears, 0, 0)
	for ; !day.After(limit); day = day.AddDate(0, 0, 1) {
		y, m, d := day.Date()
		if !c.dayMatches(y, m, d) {
			continue
		}
		if !resolveWall(y, m, d, c.lastHour, c.lastMin, c.loc).After(t) {
			continue // the day's last occurrence is already past
		}
		for _, h := range c.hours {
			if !resolveWall(y, m, d, h, c.lastMin, c.loc).After(t) {
				continue
			}
			for _, mi := range c.minutes {
				if cand := resolveWall(y, m, d, h, mi, c.loc); cand.After(t) {
					return cand
				}
			}
		}
	}
	return time.Time{}
}

// nextElapsed steps forward through instants, checking each minute's wall
// clock. A repeated hour is visited twice and a skipped hour not at all,
// because instants, not wall times, are what it walks.
func (c *cronSchedule) nextElapsed(t time.Time) time.Time {
	cur := t.Truncate(time.Minute).Add(time.Minute)
	limit := cur.AddDate(searchYears, 0, 0)
	for cur.Before(limit) {
		lt := cur.In(c.loc)
		y, m, d := lt.Date()
		var step time.Time
		if !c.dayMatches(y, m, d) {
			step = resolveWall(y, m, d+1, 0, 0, c.loc)
		} else {
			mi := lt.Minute()
			if c.minute&(1<<uint(mi)) != 0 {
				return lt
			}
			// Next allowed minute in this hour, else the first one next hour.
			ahead := c.minute >> uint(mi+1) & rangeBits(0, 58-mi)
			var delta int
			if ahead != 0 {
				delta = bits.TrailingZeros64(ahead) + 1
			} else {
				delta = 60 - mi + c.minutes[0]
			}
			step = cur.Add(time.Duration(delta) * time.Minute)
		}
		// Never step across a zone transition: the wall clock after it is not
		// what the arithmetic above assumed, so re-examine from the boundary.
		if _, end := lt.ZoneBounds(); !end.IsZero() && end.After(cur) && end.Before(step) {
			step = end
		}
		if !step.After(cur) {
			step = cur.Add(time.Minute)
		}
		cur = step
	}
	return time.Time{}
}

// resolveWall returns the instant at which the wall clock in loc first shows
// y-m-d h:mi:00. For a wall time a spring-forward skips, it returns the first
// instant after the jump. Day overflow (d+1 past month end) normalises as in
// time.Date.
func resolveWall(y int, m time.Month, d, h, mi int, loc *time.Location) time.Time {
	u := time.Date(y, m, d, h, mi, 0, 0, time.UTC)
	// UTC offsets are within ±14h (plus historic local mean time), so every
	// zone period that could contain the wall time overlaps this window.
	for s := u.Add(-15 * time.Hour); !s.After(u.Add(15 * time.Hour)); {
		lt := s.In(loc)
		_, off := lt.Zone()
		start, end := lt.ZoneBounds()
		cand := u.Add(-time.Duration(off) * time.Second)
		if cand.Before(start) {
			// At this period's offset the wall time falls before the period
			// began, and at the previous period's offset it fell after that
			// one ended: the clock jumped over it.
			return start.In(loc)
		}
		if end.IsZero() || cand.Before(end) {
			// Periods are visited in order, so the first fit is the earliest.
			return cand.In(loc)
		}
		s = end
	}
	return time.Date(y, m, d, h, mi, 0, 0, loc)
}
