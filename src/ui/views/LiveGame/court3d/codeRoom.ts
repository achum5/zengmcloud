// THE ROOM A COMPUTER'S TAB HAS FOR COMPILED CODE. What the browser compiles
// of a script to run it fast is kept apart from everything else, in a place of
// a set size - and there is one of them for the whole tab: the page, the
// league's worker, every court on a thread of its own and every builder each
// compile the same code over for themselves, and all of it goes there. Chrome
// on a Mac of today (an ARM one) has 256 MB of it (V8's kMaximalCodeRangeSize;
// 512 on an Intel or AMD processor), and once it is full the next piece that
// has to be compiled closes the page there and then: "Aw, Snap! Error code: 5",
// however much memory the computer has free. Four live games up, four builders
// beside them, came to 265-273 MB (measured 2026-12-28, --trace-gc-verbose, "Code
// space ... committed"): every time Alex had four on at once.
//
// So each has its share here, at its most as measured, and there are as many
// builders as what is up leaves room for. (What is left over past ROOM_MB: for
// the heads' workers of a game's first half a minute, and what nobody counted.)
const ROOM_MB = 225;
const SHARE_MB = {
	// The page and the league's worker together, a sim going on.
	page: 50,
	// A court, on a thread of its own or on the page.
	court: 30,
	builder: 36,
} as const;

// How many builders there is room for beside so many courts (one, always: or
// nothing would ever be built).
export const buildersBeside = (courts: number): number =>
	Math.max(
		1,
		Math.floor(
			(ROOM_MB - SHARE_MB.page - courts * SHARE_MB.court) / SHARE_MB.builder,
		),
	);
