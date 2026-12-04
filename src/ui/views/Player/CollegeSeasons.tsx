import { DataTable } from "../../components/DataTable/index.tsx";
import HideableSection from "../../components/HideableSection.tsx";
import { helpers } from "../../util/helpers.ts";
import { getCols } from "../../../common/getCols.ts";
import { schoolUrlPart } from "../../../common/college.ts";
import type { View } from "../../../common/types.ts";

type College = NonNullable<View<"player">["college"]>;
type Season = College["seasons"][number];

const STATS = ["min", "pts", "trb", "ast", "stl", "blk"] as const;

const totals = (seasons: Season[]) => {
	const sum = {
		gp: 0,
		min: 0,
		pts: 0,
		orb: 0,
		drb: 0,
		ast: 0,
		stl: 0,
		blk: 0,
		fg: 0,
		fga: 0,
		tp: 0,
		tpa: 0,
		ft: 0,
		fta: 0,
	};
	for (const s of seasons) {
		for (const key of Object.keys(sum) as (keyof typeof sum)[]) {
			sum[key] += s[key];
		}
	}
	return sum;
};

const statCells = (s: ReturnType<typeof totals>) => {
	const per = (x: number) => (s.gp > 0 ? x / s.gp : 0);
	const values = {
		min: per(s.min),
		pts: per(s.pts),
		trb: per(s.orb + s.drb),
		ast: per(s.ast),
		stl: per(s.stl),
		blk: per(s.blk),
	};
	const pct = (made: number, att: number) => (att > 0 ? (100 * made) / att : 0);
	return [
		s.gp,
		...STATS.map((stat) => helpers.roundStat(values[stat], stat)),
		helpers.roundStat(pct(s.fg, s.fga), "fgp"),
		helpers.roundStat(pct(s.tp, s.tpa), "tpp"),
		helpers.roundStat(pct(s.ft, s.fta), "ftp"),
	];
};

// His college seasons, per game, like the pro stat tables above.
export const CollegeSeasons = ({ college }: { college: College }) => {
	if (college.seasons.length === 0) {
		return null;
	}

	const cols = getCols([
		"Year",
		{ title: "School", sortType: "string" },
		{ title: "Class", desc: "Year in school", sortType: "string" },
		"stat:gp",
		...STATS.map((stat) => `stat:${stat}`),
		"stat:fgp",
		"stat:tpp",
		"stat:ftp",
	]);

	const career = totals(college.seasons);

	return (
		<HideableSection title="College">
			<DataTable
				className="mb-3 datatable-negative-margin-top"
				cols={cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={1}
				footer={{ data: ["Career", null, null, ...statCells(career)] }}
				hideAllControls
				name="Player:College"
				rows={college.seasons.map((s) => ({
					key: s.season,
					data: [
						s.season,
						<a
							href={helpers.leagueUrl([
								"school",
								schoolUrlPart({ abbrev: s.abbrev, sid: s.sid }),
								s.season,
							])}
						>
							{s.region}
						</a>,
						s.classLabel,
						...statCells(s),
					],
				}))}
			/>
		</HideableSection>
	);
};
