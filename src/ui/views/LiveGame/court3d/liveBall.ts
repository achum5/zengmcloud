import type { BallSeg, CourtTimeline } from "./director.ts";

// IS THE BALL IN PLAY? Dead from a whistle, or from when it drops through the
// net, till it is thrown back in (Rule 6 II, IV): the first time after that it
// goes from a man's hands to one of his - on the bounce or not - or, handed to
// a man who goes off on his dribble, down off his hand. Till then he may walk
// with it, stand out of bounds with it, toss it to an official: none of it is
// play. Everything that asks what a man may do with the ball asks here.

type Fly = Extract<BallSeg, { kind: "fly" }>;

const WHISTLE =
	/^(pf|ft|missFt|sub|timeout|endOfPeriod|outOfBounds|heldBall|tov|gameOver|period|overtime)/;
const DEAD_FROM = new RegExp(`${WHISTLE.source}|^(fg[A-Z]|tp$)`);

// Lower than this (feet) where it is thrown to, it is bounced there.
const BOUNCED = 1;

// Whether the j'th of the ball's pieces is a pass: from a man's hands to a
// man's, straight or off the floor.
export const isPassed = (ball: readonly BallSeg[], j: number): boolean => {
	const s = ball[j];
	if (s?.kind !== "fly" || s.dead || !("pid" in s.from)) {
		return false;
	}
	const n = ball[j + 1] as Fly | undefined;
	return (
		"pid" in s.to ||
		(s.to.z < BOUNCED && n?.kind === "fly" && !n.dead && "pid" in n.to)
	);
};

// Whether he who bounces it from the j'th piece on tosses it to an official
// after: to hand-high somewhere, nobody's of theirs.
const HAND_HIGH = 6;
const tossedAway = (ball: readonly BallSeg[], j: number): boolean => {
	const { pid } = ball[j] as Extract<BallSeg, { kind: "hold" }>;
	let k = j;
	while (ball[k]?.kind === "hold" && (ball[k] as { pid: number }).pid === pid) {
		k++;
	}
	const n = ball[k];
	return (
		n?.kind === "fly" &&
		"pid" in n.from &&
		!("pid" in n.to) &&
		n.to.z >= BOUNCED &&
		n.to.z < HAND_HIGH
	);
};

export const liveBall = (
	tl: Pick<CourtTimeline, "ball" | "beats"> &
		Partial<Pick<CourtTimeline, "fx">>,
) => {
	const { ball, beats } = tl;
	// (Heard, whatever line of the game it is for: out of bounds, the line for it
	// told only once it is to go back in.)
	const blown = (tl.fx ?? []).flatMap((x) =>
		x.kind === "whistle" ? [x.t] : [],
	);
	// (And since when the man who goes off on his dribble has had it: the ball
	// his as it went dead, he may bounce it all he likes.)
	const put: { t: number; had: number }[] = [];
	let had = -Infinity;
	for (let j = 0; j < ball.length; j++) {
		const s = ball[j]!;
		const p = ball[j - 1];
		const his = s.kind === "hold" && p?.kind === "hold" && p.pid === s.pid;
		if (!his) {
			had = s.t0;
		}
		if (isPassed(ball, j)) {
			put.push({ t: s.t0, had: Infinity });
		} else if (
			s.kind === "hold" &&
			s.style !== "hold" &&
			!s.dead &&
			j > 0 &&
			!(his && p.style !== "hold") &&
			!tossedAway(ball, j)
		) {
			put.push({ t: s.t0, had });
		}
	}
	const lineAt = (t: number): (typeof beats)[number] | undefined => {
		let last: (typeof beats)[number] | undefined;
		for (const b of beats) {
			if (b.actionStart > t) {
				break;
			}
			last = b;
		}
		return last;
	};
	return {
		// The last line of the game by t.
		lineAt,
		deadAt: (t: number): boolean => {
			const last = lineAt(t);
			let since =
				last !== undefined && DEAD_FROM.test(last.type)
					? last.actionStart
					: -Infinity;
			for (const b of blown) {
				if (b <= t && b > since) {
					since = b;
				}
			}
			return (
				since > -Infinity &&
				!put.some((x) => x.t > since && x.t <= t && x.had >= since)
			);
		},
		// When next it goes dead after t.
		deadFrom: (t: number): number =>
			beats.find((b) => b.actionStart > t && DEAD_FROM.test(b.type))
				?.actionStart ?? Infinity,
		// Whether there is a whistle in between.
		whistledIn: (t0: number, t1: number): boolean =>
			beats.some(
				(b) => b.actionStart > t0 && b.actionStart < t1 && WHISTLE.test(b.type),
			),
	};
};
