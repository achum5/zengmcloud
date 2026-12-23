import { ConfLogoAndName } from "../components/ConfLogoAndName.tsx";
import { MaybeLink } from "../components/MaybeLink.tsx";
import type { ConfIdentity } from "../../common/confs.ts";
import clsx from "clsx";
import { dropdownOptions, fitOption } from "../hooks/useDropdownOptions.tsx";
import { Fragment, memo, type ReactNode } from "react";
import { TeamLogoInline } from "../components/TeamLogoInline.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { useLeagueWord } from "../hooks/useLeagueWord.ts";
import { helpers } from "../util/helpers.ts";
import useClickable from "../hooks/useClickable.tsx";
import type { ByConf, Col, TeamSeason, View } from "../../common/types.ts";
import { TIEBREAKER_NAMES } from "../../common/constants.ts";
import { TeamMovOrDiff, teamMovOrDiffStat } from "../components/MovOrDiff.tsx";
import { ResponsiveTableWrapper } from "../components/ResponsiveTableWrapper.tsx";
import { getCol } from "../../common/getCol.ts";
import { useLocal } from "../util/local.ts";
import { getColAlignClass } from "../util/getColAlignClass.ts";
import { useCollegeTeamTid } from "../components/Controller/LevelSwitch.tsx";
import { collegeStandingsUrlParts } from "../../common/college.ts";
import { RankTag } from "../components/SchoolRank.tsx";
import { useStandingsNight } from "../components/StandingsSlider.tsx";

export type StandingsTeam =
	View<"standings">["rankingGroups"]["league"][number][number];

const record = (
	seasonAttrs: StandingsTeam["seasonAttrs"],
	type: "Home" | "Away" | "Div" | "Conf",
) => {
	const won = `won${type}` as const;
	const lost = `lost${type}` as const;
	const otl = `otl${type}` as const;
	const tied = `tied${type}` as const;

	let text = `${seasonAttrs[won]}-${seasonAttrs[lost]}`;
	if (seasonAttrs[otl] > 0) {
		text += `-${seasonAttrs[otl]}`;
	}
	if (seasonAttrs[tied] > 0) {
		text += `-${seasonAttrs[tied]}`;
	}
	return text;
};

// These styles, and flex-nowrap, are to handle overflow for long region names on the dashboard like https://stackoverflow.com/a/11877033/786644
const tdStyle = {
	maxWidth: 0,
};

export const TeamColumn = ({
	maxRank,
	noLinks,
	rank,
	season,
	t,
	includeName,
	top25,
}: {
	maxRank: number;
	rank: number | null;
	season?: number;
	// A school's Top 25 rank, beside its name.
	top25?: number;
	t: {
		tid: number;
		seasonAttrs: Pick<
			TeamSeason,
			"abbrev" | "clinchedPlayoffs" | "imgURL" | "imgURLSmall" | "region"
		> & {
			// Only required with includeName
			name?: string;
		};
	};
	includeName?: boolean;
	// (A quick look's - see LinkPreview.)
	noLinks?: boolean;
}) => {
	const rankMinWidth = 8 + 7 * (String(maxRank).length - 1);

	// Why is this one column, rather than two (one for rank, one for team) which would be simpler and avoid rankMinWidth? Because the header on the dashboard table - colspan 2 works weirdly, and colspan 1 leaves padding on the left.
	return (
		<td style={tdStyle}>
			<div className="d-flex align-items-center">
				<div
					className={clsx(
						"text-end",
						// (No logo to space it from the name.)
						!t.seasonAttrs.imgURL && !t.seasonAttrs.imgURLSmall && "me-1",
					)}
					style={{
						minWidth: rankMinWidth,
					}}
				>
					{rank !== null ? rank : null}
				</div>
				<MaybeLink
					className="lift-link d-flex align-items-center overflow-visible"
					href={helpers.leagueUrl([
						"roster",
						`${t.seasonAttrs.abbrev}_${t.tid}`,
						season,
					])}
					linked={!noLinks}
				>
					<TeamLogoInline
						imgURL={t.seasonAttrs.imgURL}
						imgURLSmall={t.seasonAttrs.imgURLSmall}
						className="mx-1 flex-shrink-0"
					/>
					<div className="text-truncate">
						<RankTag rank={top25} />
						<span className="d-none d-sm-inline">
							{t.seasonAttrs.region}
							{includeName ? ` ${t.seasonAttrs.name}` : null}
						</span>
						<span className="d-sm-none">{t.seasonAttrs.abbrev}</span>
					</div>
				</MaybeLink>
				{t.seasonAttrs.clinchedPlayoffs ? (
					<span className="ms-1">{t.seasonAttrs.clinchedPlayoffs}</span>
				) : null}
			</div>
		</td>
	);
};

// The row tooltip says what the number is over, since "how hard" only means
// something alongside "how many left".
const sosTitle = (sos: StandingsTeam["sos"]) =>
	sos
		? `${sos.gamesRemaining} game${sos.gamesRemaining === 1 ? "" : "s"} left, average opponent ${helpers.roundWinp(sos.sos)}`
		: undefined;

const GroupStandingsRow = ({
	cols,
	maxRank,
	season,
	separator,
	showTiebreakers,
	t,
	userTid,
}: Pick<View<"standings">, "season" | "showTiebreakers"> & {
	cols: StandingsCol[];
	maxRank: number;
	separator: boolean;
	t: StandingsTeam;
	userTid: number;
}) => {
	const { clicked, toggleClicked } = useClickable();

	return (
		<tr
			key={t.tid}
			className={clsx({
				"table-info": t.tid === userTid,
				"table-warning": clicked,
				separator,
			})}
			onClick={toggleClicked}
		>
			<TeamColumn
				maxRank={maxRank}
				rank={t.rank.playoffs > 0 ? t.rank.playoffs : null}
				season={season}
				t={t}
				includeName
				top25={t.top25}
			/>
			{cols.map(({ col, title, value }) => (
				<td
					key={col.title}
					className={getColAlignClass(col)}
					title={title?.(t)}
				>
					{value(t)}
				</td>
			))}
			<td>
				{showTiebreakers && t.tiebreaker
					? TIEBREAKER_NAMES[t.tiebreaker]
					: null}
			</td>
		</tr>
	);
};

export const getPtsOrGBCol = ({
	pointsFormula,
	usePts,
}: Pick<View<"standings">, "pointsFormula" | "usePts">) => {
	if (usePts) {
		return getCol("PTS", { desc: `Points (${pointsFormula})` });
	}
	return getCol("GB");
};

export const ColHeader = ({ col }: { col: Col }) => {
	return (
		<th className={getColAlignClass(col)} title={col.desc}>
			{col.title}
		</th>
	);
};

// A column of the main standings table, after the team column
type StandingsCol = {
	col: Col;
	title?: (t: StandingsTeam) => string | undefined;
	value: (t: StandingsTeam) => ReactNode;
};

export const getStandingsCols = ({
	otl,
	pointsFormula,
	ties,
	type,
	usePts,
}: Pick<
	View<"standings">,
	"otl" | "pointsFormula" | "ties" | "type" | "usePts"
>) => {
	// The college level: games back in conference play, no divisions (each
	// conference is its own), no lines or >.500 (they'd read every box score).
	const college = (type as string) === "college";

	const cols: (StandingsCol | false)[] = [
		{ col: getCol("W"), value: (t) => t.seasonAttrs.won },
		{ col: getCol("L"), value: (t) => t.seasonAttrs.lost },
		otl && { col: getCol("OTL"), value: (t) => t.seasonAttrs.otl },
		ties && { col: getCol("T"), value: (t) => t.seasonAttrs.tied },
		!usePts && {
			col: getCol("%"),
			value: (t) => helpers.roundWinp(t.seasonAttrs.winp),
		},
		{
			col: getPtsOrGBCol({ pointsFormula, usePts }),
			value: (t) =>
				usePts ? Math.round(t.seasonAttrs.pts) : t.gb[college ? "conf" : type],
		},
		usePts && {
			col: getCol("PTS%"),
			value: (t) => helpers.roundWinp(t.seasonAttrs.ptsPct),
		},
		{
			col: getCol("Home Record"),
			value: (t) => record(t.seasonAttrs, "Home"),
		},
		{
			col: getCol("Road Record"),
			value: (t) => record(t.seasonAttrs, "Away"),
		},
		!college && {
			col: getCol("Div Record"),
			value: (t) => record(t.seasonAttrs, "Div"),
		},
		{
			col: getCol("Conf Record"),
			value: (t) => record(t.seasonAttrs, "Conf"),
		},
		{ col: getCol("PS"), value: (t) => helpers.roundStat(t.stats.pts, "pts") },
		{
			col: getCol("PA"),
			value: (t) => helpers.roundStat(t.stats.oppPts, "oppPts"),
		},
		{
			col: getCol(`stat:${teamMovOrDiffStat}`),
			value: (t) => <TeamMovOrDiff stats={t.stats} />,
		},
		{ col: getCol("Streak"), value: (t) => t.seasonAttrs.streak },
		{ col: getCol("L10"), value: (t) => t.seasonAttrs.lastTen },
		!college && {
			col: {
				title: ">.500",
				desc: "Record against teams with a winning record. Opponents are judged on the record they hold now, so this re-reads itself as the season sorts out who is actually good.",
				sortType: "record",
			},
			value: (t) => t.over500,
		},
		!college && {
			col: {
				title: "ATS",
				desc: "Against the Spread record",
				sortType: "record",
			},
			value: (t) => t.ats,
		},
		{
			col: {
				title: "SOS",
				desc: "Strength of remaining schedule: the average winning percentage of the opponents still to play, weighted by how often each is played. Higher is harder.",
				sortType: "number",
			},
			title: (t) => sosTitle(t.sos),
			value: (t) => (t.sos ? helpers.roundWinp(t.sos.sos) : null),
		},
	];

	return cols.filter((col) => col !== false);
};

const width100 = {
	width: "100%",
};

const GroupStandings = ({
	name,
	pointsFormula,
	season,
	separatorIndexes,
	showTiebreakers,
	teams,
	ties,
	otl,
	type,
	usePts,
	userTid,
}: Pick<
	View<"standings">,
	| "pointsFormula"
	| "season"
	| "showTiebreakers"
	| "ties"
	| "otl"
	| "usePts"
	| "type"
> & {
	name?: string;
	separatorIndexes: number[];
	teams: StandingsTeam[];
	userTid: number;
}) => {
	const maxRank = Math.max(...teams.map((t) => t.rank.playoffs));
	const cols = getStandingsCols({ otl, pointsFormula, ties, type, usePts });
	const college = (type as string) === "college";

	return (
		<ResponsiveTableWrapper>
			<table className="table table-striped table-borderless table-sm table-hover sticky-x">
				<thead>
					<tr>
						<th
							className={clsx(
								"standings-name",
								college && "standings-name-college",
							)}
						>
							{name}
						</th>
						{cols.map(({ col }) => (
							<ColHeader key={col.title} col={col} />
						))}
						<th style={{ minWidth: 191 }}>Tiebreaker</th>
					</tr>
				</thead>
				<tbody>
					{teams.map((t, i) => (
						<GroupStandingsRow
							key={t.tid}
							cols={cols}
							maxRank={maxRank}
							t={t}
							season={season}
							separator={separatorIndexes.includes(i)}
							showTiebreakers={showTiebreakers}
							userTid={userTid}
						/>
					))}
				</tbody>
			</table>
		</ResponsiveTableWrapper>
	);
};

const SmallStandingsRow = ({
	i,
	maxPlayoffSeed,
	maxPlayoffSeedNoPlayIn,
	maxRank,
	playoffsByConf,
	ptsOrGBCol,
	season,
	t,
	usePts,
	userTid,
}: {
	i: number;
	maxPlayoffSeed: number;
	maxPlayoffSeedNoPlayIn: number;
	maxRank: number;
	playoffsByConf: ByConf;
	ptsOrGBCol: Col;
	season: number;
	t: StandingsTeam;
	usePts: boolean;
	userTid: number;
}) => {
	const { clicked, toggleClicked } = useClickable();

	return (
		<tr
			key={t.tid}
			className={clsx({
				"table-info": t.tid === userTid,
				"table-warning": clicked,
				separator: i === maxPlayoffSeed - 1 || i === maxPlayoffSeedNoPlayIn - 1,
			})}
			onClick={toggleClicked}
		>
			<TeamColumn
				maxRank={maxRank}
				rank={playoffsByConf !== false ? t.rank.conf : t.rank.league}
				season={season}
				t={t}
			/>
			<td className={getColAlignClass(ptsOrGBCol)}>
				{usePts
					? Math.round(t.seasonAttrs.pts)
					: playoffsByConf !== false
						? t.gb.conf
						: t.gb.league}
			</td>
		</tr>
	);
};

const SmallStandings = ({
	maxPlayoffSeed,
	maxPlayoffSeedNoPlayIn,
	playoffsByConf,
	pointsFormula,
	season,
	teams,
	userTid,
	usePts,
}: Pick<
	View<"standings">,
	| "maxPlayoffSeed"
	| "maxPlayoffSeedNoPlayIn"
	| "playoffsByConf"
	| "pointsFormula"
	| "season"
	| "usePts"
> & {
	teams: StandingsTeam[];
	userTid: number;
}) => {
	const maxRank = Math.max(
		...teams.map((t) => (playoffsByConf ? t.rank.conf : t.rank.league)),
	);
	const ptsOrGBCol = getPtsOrGBCol({ pointsFormula, usePts });

	return (
		<table className="table table-striped table-borderless table-hover table-sm">
			<thead>
				<tr>
					<th style={width100}>Team</th>
					<ColHeader col={ptsOrGBCol} />
				</tr>
			</thead>
			<tbody>
				{teams.map((t, i) => (
					<SmallStandingsRow
						key={t.tid}
						i={i}
						maxPlayoffSeed={maxPlayoffSeed}
						maxPlayoffSeedNoPlayIn={maxPlayoffSeedNoPlayIn}
						maxRank={maxRank}
						playoffsByConf={playoffsByConf}
						ptsOrGBCol={ptsOrGBCol}
						season={season}
						t={t}
						usePts={usePts}
						userTid={userTid}
					/>
				))}
			</tbody>
		</table>
	);
};

// The tables, for the page as it is or as of an earlier night.
const StandingsTables = memo(
	({
		confs,
		divs,
		maxPlayoffSeed,
		maxPlayoffSeedNoPlayIn,
		numPlayoffByes,
		playIn,
		playoffsByConf,
		pointsFormula,
		rankingGroups,
		season,
		shownConf,
		showTiebreakers,
		tiebreakers,
		ties,
		otl,
		type,
		userTid,
		usePts,
	}: View<"standings"> & {
		// The college conference shown, by its place in confs.
		shownConf: number;
		userTid: number;
	}) => {
		const college = (type as string) === "college";

		// Show small playoff standings if we're currently viewing the division standings and if the playoff standings differ from the division standings (like multiple divisions get grouped together to determine playoff ranking)
		const confHasMultipleDivs = confs.some(
			(conf) => divs.filter((div) => div.cid === conf.cid).length > 1,
		);
		const showSmallPlayoffStandings =
			type === "div" &&
			((playoffsByConf && confHasMultipleDivs) ||
				(!playoffsByConf && divs.length > 1));

		let groups: {
			name?: string;
			// Set for a conference heading, so it draws with its logo.
			conf?: ConfIdentity;
			subgroups: {
				name?: string;
				separatorIndexes: number[];
				teams: StandingsTeam[];
			}[];
		}[];
		if (type === "league") {
			const separatorIndexes: number[] = [];
			if (!playoffsByConf) {
				separatorIndexes.push(maxPlayoffSeed - 1);
				if (maxPlayoffSeed !== maxPlayoffSeedNoPlayIn) {
					separatorIndexes.push(maxPlayoffSeedNoPlayIn - 1);
				}
			}
			groups = [
				{
					subgroups: [
						{
							separatorIndexes,
							teams: rankingGroups.league[0]!,
						},
					],
				},
			];
		} else if (college) {
			const conf = confs[shownConf];
			// (Named in the title bar's dropdown, not again over the table.)
			groups = conf
				? [
						{
							subgroups: [
								{
									separatorIndexes: [],
									teams: rankingGroups.conf[shownConf]!,
								},
							],
						},
					]
				: [];
		} else if (type === "conf") {
			const separatorIndexes: number[] = [];
			if (playoffsByConf || confs.length === 1) {
				separatorIndexes.push(maxPlayoffSeed - 1);
				if (maxPlayoffSeed !== maxPlayoffSeedNoPlayIn) {
					separatorIndexes.push(maxPlayoffSeedNoPlayIn - 1);
				}
			}
			groups = confs.map((conf, i) => ({
				name: conf.name,
				conf,
				subgroups: [
					{
						separatorIndexes,
						teams: rankingGroups.conf[i]!,
					},
				],
			}));
		} else {
			const separatorIndexes: number[] = [];
			if ((playoffsByConf && !confHasMultipleDivs) || divs.length === 1) {
				separatorIndexes.push(maxPlayoffSeed - 1);
				if (maxPlayoffSeed !== maxPlayoffSeedNoPlayIn) {
					separatorIndexes.push(maxPlayoffSeedNoPlayIn - 1);
				}
			}
			groups = confs.map((conf) => ({
				name: conf.name,
				conf,
				subgroups: divs
					.filter((div) => div.cid === conf.cid)
					.map((div) => {
						const j = divs.indexOf(div);
						return {
							name: div.name,
							separatorIndexes,
							teams: rankingGroups.div[j]!,
						};
					}),
			}));
		}

		const tiebreakerList = (
			<>
				<p>Tiebreakers for the {season} season:</p>
				<ol>
					{tiebreakers.map((key) => (
						<li key={key}>{TIEBREAKER_NAMES[key]}</li>
					))}
				</ol>
			</>
		);

		// (Schools: no clinching, and no other levels to switch to.)
		const footer = college ? (
			<div style={{ maxWidth: 400 }}>{tiebreakerList}</div>
		) : (
			<>
				<div className="float-md-start">
					z - clinched {playoffsByConf ? "a" : "the"} #1 seed
					<br />
					{numPlayoffByes > 0 ? (
						<>
							y - clinched first round bye
							<br />
						</>
					) : null}
					x - clinched playoffs
					<br />
					{playIn ? (
						<>
							w - clinched play-in tournament
							<br />
						</>
					) : null}
					o - eliminated from playoff contention
				</div>
				<div className="float-md-end mt-3 mt-md-0" style={{ maxWidth: 400 }}>
					{tiebreakerList}
					<p>
						The value shown in the "Tiebreaker" column above means "reason this
						team is ahead of all the tied teams below it, for this level of
						standings". You can switch between division/conference/league
						standings to view the tiebreaker results at different levels.
					</p>
				</div>
			</>
		);

		const groupStandings = groups.map(({ name, conf, subgroups }, i) => (
			<Fragment key={i}>
				{conf ? (
					<h2>
						<ConfLogoAndName conf={conf} size={28} />
					</h2>
				) : name ? (
					<h2>{name}</h2>
				) : null}
				{subgroups.map((subgroup, j) => (
					<GroupStandings
						key={j}
						{...subgroup}
						pointsFormula={pointsFormula}
						season={season}
						showTiebreakers={showTiebreakers}
						otl={otl}
						ties={ties}
						type={type}
						usePts={usePts}
						userTid={userTid}
					/>
				))}
				{i === groups.length - 1 ? footer : null}
			</Fragment>
		));

		const SMALL_STANDINGS_WIDTH = 200;

		let allStandings;

		if (!showSmallPlayoffStandings) {
			// No small standings
			allStandings = (
				<div className="d-flex">
					<div style={{ minWidth: 0 }}>{groupStandings}</div>
				</div>
			);
		} else if (playoffsByConf !== false) {
			// Show small standings alongside each conference
			allStandings = (
				<Fragment>
					{groupStandings.map((confStandings, i) => {
						return (
							<div className="d-flex" key={i}>
								<div style={{ minWidth: 0 }}>{confStandings}</div>
								<div
									className="d-none d-md-block ms-3"
									style={{ minWidth: SMALL_STANDINGS_WIDTH }}
								>
									<h2>&nbsp;</h2>
									<SmallStandings
										maxPlayoffSeed={maxPlayoffSeed}
										maxPlayoffSeedNoPlayIn={maxPlayoffSeedNoPlayIn}
										playoffsByConf={playoffsByConf}
										pointsFormula={pointsFormula}
										season={season}
										teams={rankingGroups.conf[i]!}
										userTid={userTid}
										usePts={usePts}
									/>
								</div>
							</div>
						);
					})}
				</Fragment>
			);
		} else {
			// Show small standings for whole league
			allStandings = (
				<div className="d-flex">
					<div>{groupStandings}</div>
					<div
						className="d-none d-md-block ms-3"
						style={{ minWidth: SMALL_STANDINGS_WIDTH }}
					>
						<h2>&nbsp;</h2>
						<SmallStandings
							maxPlayoffSeed={maxPlayoffSeed}
							maxPlayoffSeedNoPlayIn={maxPlayoffSeedNoPlayIn}
							playoffsByConf={playoffsByConf}
							pointsFormula={pointsFormula}
							season={season}
							teams={rankingGroups.league[0]!}
							userTid={userTid}
							usePts={usePts}
						/>
					</div>
				</div>
			);
		}

		return allStandings;
	},
);

// College standings are a page per conference: the one asked for, else the
// school being looked at's (the coached or followed one).
const shownConfOf = (
	{ conf, confs, rankingGroups }: View<"standings">,
	collegeTeamTid: number | undefined,
) => {
	const asked = confs.findIndex((c) => c.cid === conf);
	const lookedAt = rankingGroups.conf.findIndex((group) =>
		group.some((t) => t.tid === collegeTeamTid),
	);
	return Math.max(0, asked >= 0 ? asked : lookedAt);
};

// The slider and the tables of the night it's on. (Apart from the page, whose
// title bar isn't drawn again as it moves.)
const StandingsNights = ({
	cid,
	collegeTeamTid,
	page,
	userTid,
}: {
	// The college conference shown.
	cid: number | undefined;
	collegeTeamTid: number | undefined;
	page: View<"standings">;
	userTid: number;
}) => {
	const { shown, slider, waiting } = useStandingsNight(page, cid);
	return (
		<>
			{slider}
			<div className={waiting ? "standings-waiting" : undefined}>
				<StandingsTables
					{...shown}
					shownConf={
						(shown.type as string) === "college"
							? shownConfOf(shown, collegeTeamTid)
							: 0
					}
					userTid={userTid}
				/>
			</div>
		</>
	);
};

const Standings = (props: View<"standings">) => {
	const { confs, season, type, userSchoolTid } = props;
	const local = useLocal(["collegeLevel", "userTid"]);
	const { collegeLevel } = local;
	const college = (type as string) === "college";
	const collegeTeamTid = useCollegeTeamTid();
	const shownConf = college ? shownConfOf(props, collegeTeamTid) : 0;
	// (The whole league's table: by its own name, NBA, when it has one.)
	const word = useLeagueWord(false);
	const standingsType =
		word === "League"
			? dropdownOptions.standingsType
			: dropdownOptions.standingsType.map((option) =>
					option.key === "league" ? { ...option, label: word } : option,
				);
	useTitleBar({
		title: "Standings",
		jumpTo: true,
		jumpToSeason: season,
		dropdown: {
			fields: [
				// A college page's conference, then its season.
				...(college && confs.length > 0
					? [
							{
								key: "conf",
								label: "Conference",
								options: confs.map((c) => ({
									key: `conf_${c.cid}`,
									...fitOption(c.abbrev ?? c.name, c.name),
								})),
								value: `conf_${confs[shownConf]!.cid}`,
								college: true,
								alwaysShow: true,
							},
						]
					: []),
				{
					key: "season",
					options: { type: "seasons" },
					value: season,
					alwaysShow: college,
				},
				{
					key: "type",
					label: "Standings type",
					options: collegeLevel
						? [
								...standingsType,
								{
									key: "college",
									label: "College",
								},
							]
						: standingsType,
					value: type,
				},
			],
			urlOverride: (values) =>
				values.type === "college"
					? collegeStandingsUrlParts(
							values.season as number,
							confs.find((c) => `conf_${c.cid}` === values.conf)?.cid,
						)
					: ["standings", values.season as number, values.type as string],
		},
	});

	return (
		<StandingsNights
			page={props}
			cid={college ? confs[shownConf]?.cid : undefined}
			collegeTeamTid={collegeTeamTid}
			// (A school's page: the school coached or followed.)
			userTid={college ? (userSchoolTid ?? -1) : local.userTid}
		/>
	);
};

export default Standings;
