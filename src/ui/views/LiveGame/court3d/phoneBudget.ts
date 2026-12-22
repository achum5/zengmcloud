// THE 3D GAME'S MEMORY BUDGET ON A PHONE: one table, each holder's share
// (MB). Safari gives a tab one allowance for everything in it - the page,
// every worker, what is on the graphics card - and past about half of it
// every clean-up of the page's memory stops the whole page, past all of it
// iOS closes the page ("3D on iPhones: the big picture", 2026-12-16). Plain
// BBGM's live game fits a phone with room to spare: it prints lines. The 3D
// builds the game (a builder beside the page, a few hundred MB while it
// works) and draws it (the card, the pictures it is painted from, heads),
// and each of those grew a feature at a time with nothing holding the whole
// to a line - till building and drawing together went past it (Ben's
// iPhone 15, 2026-12-16). So each holder the page counts (see held.ts) has
// its share here, and what makes it holds itself to it: a phone's page,
// all of its 3D, about 300 MB - beside a builder's 300-450 and the league,
// the tab about 1 GB. A computer has no shares: it draws as it always has.
//
// The page's own holders (held.ts kinds, and the card - see gpu/glCount.ts):
export const PHONE_PAGE_MB = {
	// What is on the graphics card: its pictures, points and the frame (the
	// pictures held to it by the detail ladder - see detail.ts).
	card: 110,
	// 2D canvases the page paints on, and pictures loaded to paint from.
	canvases: 40,
	pictures: 30,
	// Heads with depth (see faces.ts loadHeadDeep): the men on the floor and
	// the officials first, then the benches, then the rest of the crew -
	// made only while there is room (about 1-2 MB a head); past it a man has
	// his head as it was before heads had depth.
	heads: 60,
	// The game as staged so far (see stageCourt.ts).
	staged: 40,
} as const;
// And the rest of the tab, as the budget test tells them apart (see
// tools/court3d-memory/budget.ts): a builder at its most beside the page,
// the page's own JavaScript, the code and the browser's own, the league,
// the sounds.
export const PHONE_TAB_MB = {
	builders: 450,
	// ... and while enough of a game is built before its 3D comes up (see
	// buildFirst.ts), nothing of the 3D on the page: the builders have the
	// 3D's own share of the tab too - two at their most, the game's parts
	// staged side by side (see stageCourt.ts SIDE BY SIDE). Measured at an
	// iPhone's size (budget.ts, 2026-12-20): the tab 1423 MB building with
	// two, 1103 with one - under the 1483 the plain 3D held after it. (One
	// again the moment the page is short of memory: see stagersHere.)
	buildingFirst: 700,
	pageJs: 200,
	code: 150,
	league: 60,
	sound: 16,
} as const;

export type PageHolder = keyof typeof PHONE_PAGE_MB;
