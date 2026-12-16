// QUICK LOOKS AT WHAT A LINK OPENS (see ui/util/linkPreview.ts): what a link
// points at, and what its card shows. One kind of card per kind of thing; the
// worker fills them in (worker/api/linkPreview.ts).

export type LinkPreviewTarget = { kind: "game"; gid: number };

export const linkPreviewKey = (target: LinkPreviewTarget) =>
	`${target.kind}:${target.gid}`;

// A man the card pictures: his line in the game, or his averages before it.
export type LinkPreviewPlayer = {
	pid: number;
	name: string;
	pos?: string;
	pts: number;
	trb: number;
	ast: number;
	// Hurt now, for a game still to come.
	injury?: { type: string; gamesRemaining: number };
};

export type LinkPreviewTeam = {
	tid: number;
	abbrev: string;
	region: string;
	name: string;
	imgURL?: string;
	imgURLSmall?: string;
	won?: number;
	lost?: number;
	tied?: number;
	otl?: number;
	// A playoff game's: the team's seed and its series going in (to come) or
	// after it (played).
	playoffs?: { seed: number; won: number; lost: number };
	// A school's Top 25 rank.
	rank?: number;
	// Played: the score and each period's.
	pts?: number;
	ptsQtrs?: number[];
	players: LinkPreviewPlayer[];
};

export type LinkPreviewGame = {
	kind: "game";
	gid: number;
	season: number;
	date?: string;
	day?: number;
	// Played, being played live somewhere in the room, or still to come.
	status: "final" | "live" | "upcoming";
	overtime?: string;
	numPeriods: number;
	playoffs?: boolean;
	// Home first, as the box score has them.
	teams: [LinkPreviewTeam, LinkPreviewTeam];
	// The line, from the home side (positive: home favored), and the total.
	spread?: number;
	total?: number;
	network?: string;
};

export type LinkPreview = LinkPreviewGame;
