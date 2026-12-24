// HOW OFTEN THE SCREEN ASKS FOR A FRAME. 60 times a second, as a rule - and
// 30 on an iPhone in Low Power Mode, however little there is to draw: the
// browser hands the page a frame every 33 ms, and no more. Frames that far
// apart look just like a graphics card that can't keep up, and were taken
// for one: a picture drawn at 60 a few minutes later stepped down to 35% of
// the screen's pixels, no smoother for it, and that size kept for days
// (Alex's iPhone, 2026-12-21).
//
// Told apart by asking the screen itself: A FRAME RESTED - nothing drawn in
// one, so nothing of ours to wait for - and how long the next takes to come
// after it. As long as ever: that is the screen's own beat. Sooner: it was
// the drawing. Asked only once every frame has been coming late a while (see
// resolution.ts adjustCard: a frame in ten on time, and the screen is not
// what holds them), and then of RESTS frames, not one after another - the
// soonest of them taken, as whatever else the page is busy with only makes
// one later.

// The beat a screen is taken to have (ms), and further apart than this, one
// held back.
export const USUAL_BEAT_MS = 1000 / 60;
const HELD_BEAT_MS = 25;
const RESTS = 3;
// Frames drawn between two rested; not asked again this long after the
// screen was found not to be what holds frames up (ms).
const REST_EVERY = 12;
const ASK_AGAIN_MS = 30_000;
// A beat let go of: the typical one of the last so many frames sooner than
// this much of it.
const RECENT = 15;
const SOONER = 0.75;
// (Further apart than this: out of sight, or the page stuck - no beat.)
const BREAK_MS = 250;

export type ScreenBeat = {
	// The screen's beat, as far as is known (ms).
	ms: number;
	// When it was last asked (the answer in), and the asking under way:
	// what came after each frame rested, frames drawn since, and whether
	// the last one was rested.
	askedAt: number;
	asking?: { after: number[]; drawn: number; rested: boolean };
	// The last frame, and how far apart the last few came.
	at: number;
	recent: number[];
};

export const makeScreenBeat = (): ScreenBeat => ({
	ms: USUAL_BEAT_MS,
	askedAt: -Infinity,
	at: -Infinity,
	recent: [],
});

// Ask the screen (nothing, asked already or not long ago).
export const askBeat = (b: ScreenBeat, now: number) => {
	if (!b.asking && now - b.askedAt >= ASK_AGAIN_MS) {
		b.asking = { after: [], drawn: 0, rested: false };
	}
};

// Whether the beat is known as of `from` on: asked since, or not long
// before it.
export const beatKnown = (b: ScreenBeat, from: number) =>
	!b.asking && b.askedAt >= from - ASK_AGAIN_MS;

// One of the screen's frames, whether anything is drawn in it or not. (The
// beat, if that changed it.)
export const beatFrame = (b: ScreenBeat, now: number): number | undefined => {
	const gap = now - b.at;
	b.at = now;
	const a = b.asking;
	const rested = a?.rested ?? false;
	if (a) {
		a.rested = false;
	}
	if (gap > BREAK_MS) {
		b.recent = [];
		return;
	}
	const was = b.ms;
	if (a && rested) {
		a.after.push(gap);
		if (a.after.length >= RESTS) {
			b.asking = undefined;
			b.askedAt = now;
			b.recent = [];
			const soonest = Math.min(...a.after);
			b.ms = soonest > HELD_BEAT_MS ? soonest : USUAL_BEAT_MS;
		}
	} else if (b.ms > USUAL_BEAT_MS) {
		b.recent.push(gap);
		if (b.recent.length > RECENT) {
			b.recent.shift();
		}
		const mid = [...b.recent].sort((x, y) => x - y)[b.recent.length >> 1]!;
		if (b.recent.length === RECENT && mid < b.ms * SOONER) {
			b.ms = USUAL_BEAT_MS;
			b.askedAt = -Infinity;
			b.recent = [];
		}
	}
	return b.ms === was ? undefined : b.ms;
};

// Whether to rest this frame, one that would be drawn (told once a frame).
export const restNow = (b: ScreenBeat): boolean => {
	const a = b.asking;
	if (!a) {
		return false;
	}
	a.drawn += 1;
	if (a.drawn <= REST_EVERY) {
		return false;
	}
	a.drawn = 0;
	a.rested = true;
	return true;
};

// THE SCREEN'S TURNS, COUNTED AS THEY COME: how many of them it is on by, a
// frame's time apart each. A turn is told of when the page gets to it, not
// when the screen came round to it, so one begun late is still that turn, and
// the next comes sooner after it: reckoned by the time between two of them
// alone, each of those read as a frame lost - more frames seen and lost in ten
// seconds than the screen has (Alex's iPhone, 2026-12-24). So told by the
// earliest they have come, moved along with the screen's own clock a little at
// a time. (More than a frame's time late, taken for the turn after: none at
// all, the one that does come in that turn.) `late`: by how much, ms.
const EARLY = 0.2;
const TURNS_ON = 0.02;
export type ScreenTurns = { from: number; late: number };
export const makeScreenTurns = (): ScreenTurns => ({
	from: Number.NaN,
	late: 0,
});
export const turnsOn = (t: ScreenTurns, now: number, beat: number): number => {
	if (Number.isNaN(t.from)) {
		t.from = now;
		return 1;
	}
	const on = Math.max(0, Math.floor((now - t.from) / beat + EARLY));
	const turn = t.from + on * beat;
	t.late = Math.max(0, now - turn);
	t.from = now < turn ? now : turn + t.late * TURNS_ON;
	return on;
};
