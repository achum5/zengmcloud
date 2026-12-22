// EACH TEAM'S SYSTEM OF PLAY. NBA teams run what their coaches teach: how
// often they set ball screens, run men off screens away from the ball, hand
// it off, post up, and how they guard ball screens - and from team to team
// it differs 3 to 9 times more than chance would have it (631 SportVU games
// of 2015-16: off-ball screens 60 to 116 a hundred trips, ball screens 46
// to 92, drop coverage on 45 to 77% of ball screens). Little of it is who is
// on the floor: told from the five men's ratings alone, a team's mix comes
// out at corr 0.4 at best (posts 0.6). In NBA tracking a team's system is in
// where its men stand and go too, but here they are placed and moved by nets
// that know no team - so each of the 30 teams' systems is fitted as a tilt
// on the action planner's choices (`settings.sets`): per kind of action, how
// much more or less the offense runs it (`o`: none, drive, post, iso, ball
// screen, handoff, cut, off-ball screen; none 0), per coverage how much more
// or less the defense plays it (`d`: switch, trap, show, drop, level) -
// fitted so that over everybody's states pooled, the planner runs each
// team's own mix (against the games held out: corr 0.6 to 0.85 over the 30
// teams for the offense, 0.5 to 0.8 for the defense). A team here runs one
// of them, the same on every device and every night: which, its team id
// says. A man the game knows no team for: none (the league's run of play, as
// before).
//
// (And the offense's own way in the rest: `f` where its men are laid, `p`
// who the ball goes to next, when and where, `m` how its men move - each a
// few numbers a team, beside what those nets see (nets.ts: rows `.wt`), every
// other weight as it was. Without them the action called was a team's own,
// but the floor it was played from the league's, and all that nobody had
// called: over the same plays the 30 systems' ball screens differed 55% as
// much as the teams', their handoffs 5%, their spacing not at all. `f` and
// `p` are fitted as the tilts were, over everybody's states pooled: an NBA
// team's men are on their way to its spots already as a play begins, and so
// numbers fitted to each state as it is carry a tenth of it; ours begin where
// any team's do.)
export type Systems = {
	o: number[][];
	d: number[][];
	f?: number[][];
	p?: number[][];
	m?: number[][];
};
export type TeamSystems = {
	o: readonly number[];
	d: readonly number[];
	f?: readonly number[];
	p?: readonly number[];
	m?: readonly number[];
};

// How strongly each of them pulls. What is called is not all played, and
// what nobody called is played too, so the pull is such that what is PLAYED
// differs from team to team as much as the NBA teams' own play does (the 30
// systems over the same 221 half-court plays, against 631 games): per kind of
// action in `o`'s order, and one each for `f`, `p`, `m`.
export const SYS_LEAN = {
	o: [1, 2, 2, 2, 1.45, 1.7, 1.5, 1.9],
	f: 2.1,
	p: 2.2,
	m: 4,
};

// (A team id to one of the systems: ids next to one another - a league's
// teams - to systems all their own, as far as there are systems; integer
// steps only, nothing a device does its own way.)
const gcd = (a: number, b: number): number => (b === 0 ? a : gcd(b, a % b));
export const systemIndexOf = (tid: number, n: number): number => {
	let m = 7;
	while (gcd(m, n) !== 1) {
		m += 2;
	}
	const t = ((Math.trunc(tid) % n) + n) % n;
	return (t * m + 11) % n;
};

// The offense's and the defense's system, or none where a team is not known.
export const systemsOf = (
	S: Systems,
	offTid: number | undefined,
	defTid: number | undefined,
): TeamSystems => {
	const own = (
		rows: number[][],
		tid: number | undefined,
		lean: number | readonly number[] = 1,
	): number[] =>
		tid === undefined
			? new Array<number>(rows[0]!.length).fill(0)
			: rows[systemIndexOf(tid, rows.length)]!.map(
					(x, k) => x * (typeof lean === "number" ? lean : lean[k]!),
				);
	return {
		o: own(S.o, offTid, SYS_LEAN.o),
		d: own(S.d, defTid),
		...(S.f ? { f: own(S.f, offTid, SYS_LEAN.f) } : {}),
		...(S.p ? { p: own(S.p, offTid, SYS_LEAN.p) } : {}),
		...(S.m ? { m: own(S.m, offTid, SYS_LEAN.m) } : {}),
	};
};

// A TILT KEPT AT ANOTHER LEVEL. A team's tilt is of the odds the net gives,
// and says how many times as often as the league it runs a kind of action.
// Where that kind's odds are raised by `level` (engine.ts ACT_ODDS) for all
// teams, most of them near sure to run it, the same tilt of the odds is worth
// far less. So: what to add to its odds, tilt and level already in them, for
// it to be run as many times as often as the league as the net has it.
// `mine` and `rest`: the weights of its options and of all the others.
const SURE = 0.97;
export const tiltAtLevel = (
	mine: number,
	rest: number,
	tilt: number,
	level: number,
): number => {
	if (tilt === 0 || !(mine > 0) || !(rest > 0)) {
		return 0;
	}
	const p = (w: number) => w / (w + rest);
	const times = p(mine * Math.exp(-level)) / p(mine * Math.exp(-level - tilt));
	const now = p(mine);
	const want = Math.min(SURE, p(mine * Math.exp(-tilt)) * times);
	return Math.log(want / (1 - want)) - Math.log(now / (1 - now));
};
