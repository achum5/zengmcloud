// HOW OFTEN THE PICTURE IS DRAWN.
//
// Every frame drawn costs the same whatever the screen: everybody's moment
// worked out, the new poses among them made, the whole picture put together.
// So it is drawn at most 60 times a second - a screen that refreshes 90 or
// 120 times a second gets every second or third of them, not twice the work
// for motion nobody can tell from 60.
//
// And a device that can't draw 60 - its typical frame, a few seconds at a
// time, coming slower than 50 a second with the drawing what takes the time -
// draws a steady 30 instead: half the work, and smoother than an uneven 40
// with the odd long frame in it. So does a phone that draws 60 only flat
// out, its frames taking all but the last few ms between them: run like
// that, a phone gets hot - dims its screen, and slows down further the
// hotter it gets, to well under 30. (Held to 30 as soon as its frames took
// half the time between them, a phone that drew 60 smoothly was held to 30
// for good - not as fluid as it could be.) Back to 60 once a
// frame at 30 takes so little that 60 would leave room to spare, and then
// not again for a while.
//
// (And never more than 30 on a device its owner has told to take it easy: see
// quality.ts.)
//
// Paused, the game holds still - only the crowd and the benches move - and 30
// is plenty. Off the screen (scrolled away to the box score), nothing is
// drawn at all: the game goes on, as it does in a tab out of sight.

export const FAST = 60;
export const SLOW = 30;
// Settling in (faces loading, the first poses made) before judging, and
// after a change; how long a stretch is judged over; how many in a row must
// agree.
const SETTLE_MS = 2500;
const STRETCH_MS = 3000;
const AGREE = 2;
// Slower than this between frames (ms, typically), with this much of each
// spent drawing: down to SLOW.
const SLOW_GAP_MS = 20;
const SLOW_WORK_MS = 10;
// (A phone: down to SLOW, however often its frames come, once its work takes
// this much of the time between them.)
const PHONE_BUSY = 0.75;
// At SLOW, a frame drawn in under this (typically): up to FAST again - but
// not within this long of going down to SLOW, and only so many times.
const FAST_WORK_MS = 6;
const RETRY_MS = 20_000;
const MAX_RISES = 3;
// A frame due this soon is drawn now: the screen's own frames don't land
// exactly on ours.
export const SLACK_MS = 3;

export type Pace = {
	fps: typeof FAST | typeof SLOW;
	// The frame drawn last's turn on the screen (see slotOf).
	slot: number;
	// The last frame drawn, and when the rate last changed (or the stretch
	// began), and the stretch so far: the time between frames and drawing
	// each (ms).
	drawnAt: number;
	since: number;
	from: number;
	gaps: number[];
	work: number[];
	said: number[];
	droppedAt: number;
	// The most it is ever drawn at (see quality.ts fps).
	most: typeof FAST | typeof SLOW;
	rises: number;
	// A phone (see Court3D): kept from running flat out, not just from
	// falling behind.
	phone: boolean;
	// Held at FAST whatever happens (a test of how fast the device draws:
	// see gpu/setting.ts).
	fixed?: boolean;
	// One of several games up at once (see EVEN BEFORE FAST).
	even?: Even;
	// (The work done on the frame about to be drawn before its turn came,
	// ms: see courtFrames.ts `ahead`.)
	before?: number;
};

// EVEN BEFORE FAST: ONE OF SEVERAL GAMES UP AT ONCE. Four games on a
// computer are drawn by four threads, one card and one browser putting their
// pictures on the screen, and which of them runs out first is not a court's
// to know: its own work can be done with time to spare and every third frame
// late all the same. So it goes by what is seen - its frames late, a share of
// them, for a few seconds: down to SLOW, every frame of it in its turn, and
// up again once a frame's work leaves room for it and the slow ones come on
// time. A try at FAST that does not last is not made again for twice as long
// each time, so a computer that can't isn't tried on all night.
export type Even = {
	retryMs: number;
	roseAt: number;
	late: number;
};
const LATE_GAP = 1.5;
const LATE_SHARE = 0.2;
const LATE_SHARE_SLOW = 0.05;
const EVEN_WORK_MS = 12;
const EVEN_RETRY_MS = 15_000;
const EVEN_RETRY_MOST_MS = 240_000;
// (A rise that has held this long, held: the next fall waits as the first.)
const EVEN_HELD_MS = 60_000;
export const makeEvenPace = (now: number, most?: Pace["most"]): Pace => ({
	...makePace(now, false, most),
	even: { retryMs: EVEN_RETRY_MS, roseAt: -Infinity, late: 0 },
});
const evenVerdict = (pace: Pace, even: Even, now: number, work: number) => {
	const late = even.late;
	if (pace.fps === FAST) {
		return late > LATE_SHARE ? -1 : 0;
	}
	return late <= LATE_SHARE_SLOW &&
		work < EVEN_WORK_MS &&
		now - pace.droppedAt > even.retryMs
		? 1
		: 0;
};

export const makePace = (
	now: number,
	phone = false,
	most: Pace["most"] = FAST,
): Pace => ({
	fps: most,
	most,
	slot: -Infinity,
	drawnAt: -Infinity,
	since: now,
	from: now,
	gaps: [],
	work: [],
	said: [],
	droppedAt: -Infinity,
	rises: 0,
	phone,
});

// The rate frames are drawn at now - paused, no more than SLOW.
export const rateOf = (pace: Pace, paused = false): number =>
	paused ? Math.min(pace.fps, SLOW) : pace.fps;

// (Drawn at FAST: no sooner than this after the last frame's turn - see
// due. Work between the game's frames keeps to it too: see
// betweenFrames.ts.)
export const FRAME_GAP_MS = 1000 / FAST - SLACK_MS;

// EACH FRAME'S TURN ON THE SCREEN. A frame is due a frame's time after the
// last one's turn - not after the moment it began: Safari's animation
// frames are timed from when the page gets round to them, not from the
// screen's refresh, so one begun a few ms late (the page's thread busy with
// the frame worked out ahead, the browser clearing up) read as if the
// screen's next refresh came early - not due - and that frame was dropped:
// two frames 25-30 ms apart with the page free (Alex's iPhone, 12-18,
// a frame in 20 of them). So the turns keep to the screen's own beat: the
// next turn a frame's time on from the last, however late a frame began
// in its own; the earliest a frame has come taken as the beat (a frame
// sooner than its turn moves the turns to it); a whole frame's time or more
// late - the device behind, or nothing drawn a while - begins the turns
// again from it. (`last`: the last frame's turn; `now`: this one's time;
// `gap`: a frame's time, ms.)
export const slotOf = (last: number, now: number, gap: number): number => {
	const turn = last + gap;
	return now < turn || now - turn >= gap ? now : turn;
};

// THE MOMENT SHOWN, AFTER A LATE FRAME. A frame worked out ahead shows the
// moment its turn was to come at. Come a turn late, it shows a moment that
// much behind - and the next, worked out for right on time, jumped on by two
// frames' worth: the picture held, then lurched, a few times a second on a
// desktop with a game coming in beside it. So the moment shown stays that
// much behind instead, and makes it good a share a frame: one late frame
// over the next several, and with frames late again and again, everybody
// moved on by about the typical time between them. (By so many ms a frame
// instead, a frame late in every four was never made good: as far behind as
// it may be, and each one a lurch again.) `lateNow`: how far behind the next
// frame's moment may be (ms), of the one drawn now having been `behind` its
// time - never further than LATE_MOST_MS, so what is heard and seen stay
// together, and a long stop is caught up at once.
const LATE_MOST_MS = 50;
const MAKE_GOOD = 0.25;
export const lateNow = (behind: number): number =>
	behind < 1 ? 0 : Math.min(LATE_MOST_MS, behind * (1 - MAKE_GOOD));

// Whether to draw a frame now.
export const due = (pace: Pace, now: number, paused = false): boolean =>
	now - pace.slot >= 1000 / rateOf(pace, paused) - SLACK_MS;

const median = (xs: number[]) => {
	const s = [...xs].sort((a, b) => a - b);
	return s[s.length >> 1] ?? 0;
};

// A frame was drawn at `now`, taking `workMs`: the books kept, and true if
// the rate just changed. (A frame drawn after a break in drawing - off the
// screen, out of sight - or held to SLOW while paused starts a fresh
// stretch rather than counting a gap that says nothing about the device.)
export const drawn = (
	pace: Pace,
	now: number,
	workMs: number,
	paused = false,
): boolean => {
	const gap = now - pace.drawnAt;
	pace.drawnAt = now;
	pace.slot = slotOf(pace.slot, now, 1000 / rateOf(pace, paused));
	if (now - pace.since < SETTLE_MS || gap > 250 || paused) {
		pace.from = now;
		pace.gaps = [];
		pace.work = [];
		return false;
	}
	pace.gaps.push(gap);
	pace.work.push(workMs + (pace.before ?? 0));
	if (now - pace.from < STRETCH_MS) {
		return false;
	}
	const gapMs = median(pace.gaps);
	const work = median(pace.work);
	const { even } = pace;
	if (even) {
		const most = (1000 / pace.fps) * LATE_GAP;
		even.late = pace.gaps.filter((x) => x > most).length / pace.gaps.length;
	}
	pace.from = now;
	pace.gaps = [];
	pace.work = [];
	if (pace.fixed || pace.most === SLOW) {
		return false;
	}
	let verdict = 0;
	if (even) {
		verdict = evenVerdict(pace, even, now, work);
	} else if (
		pace.fps === FAST &&
		((gapMs > SLOW_GAP_MS && work > SLOW_WORK_MS) ||
			(pace.phone && work > gapMs * PHONE_BUSY))
	) {
		verdict = -1;
	} else if (
		pace.fps === SLOW &&
		work < FAST_WORK_MS &&
		now - pace.droppedAt > RETRY_MS &&
		pace.rises < MAX_RISES
	) {
		verdict = 1;
	}
	pace.said.push(verdict);
	// (Only just tried at FAST again: no second look at it.)
	const agree = even && now - even.roseAt < EVEN_HELD_MS ? 1 : AGREE;
	const last = pace.said.slice(-agree);
	if (verdict === 0 || last.length < agree || last.some((v) => v !== verdict)) {
		return false;
	}
	pace.said = [];
	pace.since = now;
	if (verdict < 0) {
		pace.fps = SLOW;
		pace.droppedAt = now;
		if (even) {
			even.retryMs =
				now - even.roseAt < EVEN_HELD_MS
					? Math.min(EVEN_RETRY_MOST_MS, even.retryMs * 2)
					: EVEN_RETRY_MS;
		}
	} else {
		pace.fps = FAST;
		pace.rises += 1;
		if (even) {
			even.roseAt = now;
		}
	}
	return true;
};
