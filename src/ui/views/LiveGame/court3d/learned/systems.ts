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
export type Systems = { o: number[][]; d: number[][] };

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
): { o: readonly number[]; d: readonly number[] } => ({
	o:
		offTid === undefined
			? new Array<number>(S.o[0]!.length).fill(0)
			: S.o[systemIndexOf(offTid, S.o.length)]!,
	d:
		defTid === undefined
			? new Array<number>(S.d[0]!.length).fill(0)
			: S.d[systemIndexOf(defTid, S.d.length)]!,
});
