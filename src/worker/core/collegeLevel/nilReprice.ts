import { nilPaidAt, recruitNilValue } from "../../../common/collegeNil.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { league } from "../index.ts";
import { nilBudgetOf } from "./athleticDirector.ts";
import { nilScale, returningNilAsk, transferNilAsk } from "./nilMoney.ts";
import { collegeLevelPlayers } from "./players.ts";
import { schoolSeasonNow } from "./read.ts";
import { classSizeFor } from "./setup.ts";

// A league whose college level ran on the old NIL money (before the
// real-life rebuild, 2026-12-08: Kentucky about $6M a season, the best
// player $1.8M) gets the new money once, at its next college day: every
// deal on a roster or signed for next season, every recruit's and
// transfer's ask, Stay or Leave asks, and the season's payroll and budget,
// as the new model has them; a coach's offers out move with the asks.
export const repriceNil = async () => {
	if ((g.get("collegeNilModel") ?? 1) >= 2) {
		return;
	}
	const schools = await idb.cache.schools.getAll();
	if (schools.length === 0) {
		await league.setGameAttributes({ collegeNilModel: 2 });
		return;
	}
	const season = g.get("season");
	const scale = nilScale();
	const prestige = new Map(schools.map((s) => [s.sid, s.prestige]));
	const players = await collegeLevelPlayers();

	// Everyone in college (rosters, and transfers in the portal) ranked by
	// value, as Stay or Leave ranks them.
	const inCollege = players.filter(
		(p) =>
			p.school &&
			p.school.exit === undefined &&
			p.school.year0 <= season &&
			(!p.recruit || p.recruit.transfer),
	);
	const pct = new Map(
		[...inCollege]
			.sort((a, b) => b.value - a.value)
			.map((p, i) => [p.pid, i / inCollege.length]),
	);
	const classSize = classSizeFor(schools.length);

	// Freshmen this season and signees for next: priced as a class, by
	// value, as recruiting priced them.
	const classRank = new Map<number, number>();
	for (const year0 of [season, season + 1]) {
		const freshmen = players
			.filter(
				(p) =>
					p.school &&
					!p.recruit &&
					p.school.exit === undefined &&
					p.school.year0 === year0,
			)
			.sort((a, b) => b.value - a.value);
		for (const [i, p] of freshmen.entries()) {
			classRank.set(p.pid, i + 1);
		}
	}

	const scaleOffers = (
		coached: Record<number, { offer?: number }> | undefined,
		ratio: number,
	) => {
		for (const c of Object.values(coached ?? {})) {
			if (c.offer !== undefined) {
				c.offer = Math.round((c.offer * ratio) / 5) * 5;
			}
		}
	};

	for (const p of players) {
		const ps = p.school;
		const rec = p.recruit;
		if (rec) {
			const ask = rec.transfer
				? transferNilAsk(pct.get(p.pid) ?? 1)
				: Math.max(1, Math.round(recruitNilValue(rec.rank, classSize) * scale));
			scaleOffers(rec.coached, ask / Math.max(1, rec.ask));
			rec.ask = ask;
		} else if (ps && ps.exit === undefined) {
			const P = prestige.get(ps.sid) ?? 50;
			const r = classRank.get(p.pid);
			ps.nil =
				r !== undefined
					? nilPaidAt(
							Math.max(1, Math.round(recruitNilValue(r, classSize) * scale)),
							P,
						)
					: returningNilAsk(pct.get(p.pid) ?? 1, P);
			const paid = ps.paid?.find((row) => row.season === season);
			if (paid && ps.year0 <= season) {
				paid.nil = ps.nil;
			}
			if (p.stay && p.stay.season === season) {
				const ask = returningNilAsk(pct.get(p.pid) ?? 1, P);
				if (p.stay.offer !== undefined) {
					p.stay.offer =
						Math.round((p.stay.offer * ask) / Math.max(1, p.stay.ask) / 5) * 5;
				}
				p.stay.ask = ask;
			}
		} else {
			continue;
		}
		await idb.cache.players.put(p);
	}

	// This season's rows: the payroll from here on and the budget.
	const payrolls = new Map<number, number>();
	for (const p of players) {
		const ps = p.school;
		if (ps && ps.exit === undefined && !p.recruit && ps.year0 <= season) {
			payrolls.set(ps.sid, (payrolls.get(ps.sid) ?? 0) + (ps.nil ?? 0));
		}
	}
	for (const s of schools) {
		const ss = await schoolSeasonNow(s.sid, season);
		if (ss) {
			ss.nilPayroll = payrolls.get(s.sid) ?? 0;
			ss.nilBudget = nilBudgetOf(s);
			await idb.cache.teamSeasons.put(ss as any);
		}
	}

	await league.setGameAttributes({ collegeNilModel: 2 });
};
