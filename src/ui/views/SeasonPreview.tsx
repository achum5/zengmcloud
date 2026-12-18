import { coarseAtLevel } from "../../common/coarsenRating.ts";
import { useCoarseRules } from "../util/coarseLevel.ts";
import clsx from "clsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import type { View } from "../../common/types.ts";
import { MoreLinks } from "../components/MoreLinks.tsx";
import { arrow } from "./Trade/Summary.tsx";
import { RatingWithChange } from "../components/RatingWithChange.tsx";
import { RecordAndPlayoffs } from "../components/RecordAndPlayoffs.tsx";
import { PlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { useLocal } from "../util/local.ts";
import {
	coarsenRating,
	coarsenRatingChange,
} from "../../common/coarsenRating.ts";
import { showTeamOvr } from "../../common/teamRatings.ts";
import { schoolTid } from "../../common/college.ts";

const PlayerList = ({
	challengeNoRatings,
	players,
	season,
	showDraftPick,
	userTid,
}: {
	challengeNoRatings: boolean;
	players:
		| View<"seasonPreview">["playersTop"]
		| View<"seasonPreview">["playersImproving"]
		| View<"seasonPreview">["playersDeclining"]
		| View<"seasonPreview">["playersTopRookies"]
		| View<"seasonPreview">["playersNewTeam"];
	season: number;
	showDraftPick?: boolean;
	userTid: number;
}) => {
	if (players.length === 0) {
		return <p>None</p>;
	}

	return (
		<ol
			style={{
				paddingLeft: 20,
			}}
		>
			{players.map((p, i) => (
				<li
					key={p.pid}
					className={clsx({
						"mt-2": i > 0,
					})}
				>
					<span
						className={clsx({
							"p-1 table-info": userTid === p.tid,
						})}
					>
						<PlayerNameLabels
							pid={p.pid}
							season={season}
							pos={p.ratings.pos}
							skills={p.ratings.skills}
							defaultWatch={p.watch}
							firstName={p.firstName}
							lastName={p.lastName}
						/>
						<span className="ms-2">
							{"prevTid" in p ? (
								<>
									<a
										href={helpers.leagueUrl([
											"roster",
											`${p.prevAbbrev}_${p.prevTid}`,
											season - 1,
										])}
									>
										{p.prevAbbrev}
									</a>{" "}
									{arrow}{" "}
								</>
							) : null}
							<a
								href={helpers.leagueUrl([
									"roster",
									`${p.abbrev}_${p.tid}`,
									season,
								])}
							>
								{p.abbrev}
							</a>
						</span>
					</span>
					<br />
					{!challengeNoRatings ? (
						<>
							<RatingWithChange change={p.ratings.dovr}>
								{p.ratings.ovr}
							</RatingWithChange>{" "}
							ovr,{" "}
							<RatingWithChange change={p.ratings.dpot}>
								{p.ratings.pot}
							</RatingWithChange>{" "}
							pot,{" "}
						</>
					) : null}
					{p.age} yo
					{showDraftPick ? (
						<>
							,{" "}
							{p.collegeStars !== undefined
								? `${p.collegeStars}-star`
								: p.draft.round > 0
									? `${p.draft.round}-${p.draft.pick}`
									: "undrafted"}
						</>
					) : null}
				</li>
			))}
		</ol>
	);
};

const TeamList = ({
	challengeNoRatings,
	college,
	teams,
	season,
	userTid,
}: {
	challengeNoRatings: boolean;
	college: boolean;
	teams: View<"seasonPreview">["teamsTop"];
	season: number;
	userTid: number;
}) => {
	const { hideRatingsOnesDigit: coarseOn, hideTeamRatings } = useLocal([
		"hideRatingsOnesDigit",
		"hideTeamRatings",
	]);
	const coarseRules = useCoarseRules();
	// (Not for this device's own team: its players are shown exact.)
	const coarseTeam = (tid: number) =>
		coarseOn &&
		coarseAtLevel(coarseRules.level, college ? "college" : "pro") &&
		!coarseRules.exactTids.includes(tid);

	if (teams.length === 0) {
		return <p>None</p>;
	}

	return (
		<ol
			style={{
				paddingLeft: 15,
			}}
		>
			{teams.map((t, i) => (
				<li
					key={t.tid}
					className={clsx({
						"mt-3": i > 0,
					})}
				>
					<span
						className={clsx({
							"p-1 table-info": userTid === t.tid,
						})}
					>
						<a
							href={helpers.leagueUrl([
								"roster",
								`${t.abbrev}_${t.tid}`,
								season,
							])}
						>
							{t.region} {t.name}
						</a>
						{showTeamOvr({ challengeNoRatings, hideTeamRatings }) ? (
							<>
								,{" "}
								<RatingWithChange
									change={
										coarseTeam(t.tid)
											? coarsenRatingChange(t.ovr, t.dovr)
											: t.dovr
									}
								>
									{coarseTeam(t.tid) ? coarsenRating(t.ovr) : t.ovr}
								</RatingWithChange>{" "}
								ovr
							</>
						) : null}
					</span>
					{t.lastSeason ? (
						<div>
							Last season:{" "}
							<RecordAndPlayoffs
								college={college}
								cid={t.lastSeason.cid}
								lost={t.lastSeason.lost}
								option="noSeason"
								otl={t.lastSeason.otl}
								roundsWonText={t.lastSeason.roundsWonText}
								roundsWonPage={t.lastSeason.roundsWonPage}
								season={season - 1}
								tied={t.lastSeason.tied}
								won={t.lastSeason.won}
							/>
						</div>
					) : null}
					{t.players.map((p) => (
						<div key={p.pid} className="text-body-secondary mt-2">
							<PlayerNameLabels
								pid={p.pid}
								season={season}
								pos={p.ratings.pos}
								skills={p.ratings.skills}
								defaultWatch={p.watch}
								firstName={p.firstName}
								lastName={p.lastName}
							/>
							<br />
							{!challengeNoRatings ? (
								<>
									{p.ratings.ovr} ovr, {p.ratings.pot} pot,{" "}
								</>
							) : null}
							{p.age} yo
						</div>
					))}
				</li>
			))}
		</ol>
	);
};

// The college level's one season type, which marks the page as college's.
const COLLEGE_TYPE = [{ key: "college", label: "College" }];

const SeasonPreview = ({
	college: collegeLevelPage,
	playersDeclining,
	playersImproving,
	playersNewTeam,
	playersTop,
	playersTopRookies,
	season,
	teamsDeclining,
	teamsImproving,
	teamsTop,
}: View<"seasonPreview">) => {
	useTitleBar({
		title: "Season Preview",
		dropdown: {
			fields: [
				{ key: "season", options: { type: "seasons" }, value: season },
				...(collegeLevelPage
					? [
							{
								key: "type" as const,
								label: "Pro or college",
								options: COLLEGE_TYPE,
								value: "college",
							},
						]
					: []),
			],
			view: "seasonPreview",
		},
	});
	const {
		challengeNoRatings,
		college: collegeLeague,
		hideTeamRatings,
		schoolSid,
		userTid: userProTid,
	} = useLocal([
		"challengeNoRatings",
		"college",
		"hideTeamRatings",
		"schoolSid",
		"userTid",
	]);
	const college = collegeLeague || collegeLevelPage;
	// The college level: the coach's school.
	const userTid = collegeLevelPage
		? schoolSid === undefined
			? Number.NaN
			: schoolTid(schoolSid)
		: userProTid;

	// Ordering the league's teams by strength is the one thing a league that
	// hides team ratings is hiding.
	const showTeamLists = showTeamOvr({ challengeNoRatings, hideTeamRatings });

	return (
		<>
			<MoreLinks
				type="league"
				college={collegeLevelPage}
				page="season_preview"
			/>
			<div style={{ maxWidth: 1400 }}>
				<div className="row">
					<div className="col-sm-6 col-md-4 col-lg-3">
						<h2>Top Players</h2>
						<PlayerList
							challengeNoRatings={challengeNoRatings}
							players={playersTop}
							season={season}
							userTid={userTid}
						/>
					</div>
					<div className="col-sm-6 col-md-4 col-lg-3">
						<h2>Improving Players</h2>
						<PlayerList
							challengeNoRatings={challengeNoRatings}
							players={playersImproving}
							season={season}
							userTid={userTid}
						/>
					</div>
					<div className="col-sm-6 col-md-4 col-lg-3">
						<h2>Declining Players</h2>
						<PlayerList
							challengeNoRatings={challengeNoRatings}
							players={playersDeclining}
							season={season}
							userTid={userTid}
						/>
					</div>
					<div className="col-sm-6 col-md-4 col-lg-3">
						<h2>{college ? "Top Freshmen" : "Top Rookies"}</h2>
						<PlayerList
							challengeNoRatings={challengeNoRatings}
							players={playersTopRookies}
							season={season}
							userTid={userTid}
							showDraftPick
						/>
					</div>
					{showTeamLists ? (
						<>
							<div className="col-sm-6 col-md-4 col-lg-3">
								<h2>Top Teams</h2>
								<TeamList
									challengeNoRatings={challengeNoRatings}
									college={collegeLevelPage}
									teams={teamsTop}
									season={season}
									userTid={userTid}
								/>
							</div>
							<div className="col-sm-6 col-md-4 col-lg-3">
								<h2>Improving Teams</h2>
								<TeamList
									challengeNoRatings={challengeNoRatings}
									college={collegeLevelPage}
									teams={teamsImproving}
									season={season}
									userTid={userTid}
								/>
							</div>
							<div className="col-sm-6 col-md-4 col-lg-3">
								<h2>Declining Teams</h2>
								<TeamList
									challengeNoRatings={challengeNoRatings}
									college={collegeLevelPage}
									teams={teamsDeclining}
									season={season}
									userTid={userTid}
								/>
							</div>
						</>
					) : null}
					<div className="col-sm-6 col-md-4 col-lg-3">
						<h2>
							{collegeLevelPage ? "Top Transfers" : "Top Players on New Teams"}
						</h2>
						<PlayerList
							challengeNoRatings={challengeNoRatings}
							players={playersNewTeam}
							season={season}
							userTid={userTid}
						/>
					</div>
				</div>
			</div>
		</>
	);
};

export default SeasonPreview;
