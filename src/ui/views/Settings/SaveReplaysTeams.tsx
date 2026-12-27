import {
	COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS,
	COLLEGE_SAVE_REPLAYS_DRAMATIC,
	COLLEGE_SAVE_REPLAYS_EVENTS,
	COLLEGE_SAVE_REPLAYS_NATIONAL,
	COLLEGE_SAVE_REPLAYS_PROSPECTS,
	COLLEGE_SAVE_REPLAYS_SECOND,
	COLLEGE_SAVE_STORIES_RECAP,
	SAVE_REPLAYS_ALL_PLAYOFFS,
	SAVE_REPLAYS_ALL_STAR,
	SAVE_REPLAYS_DRAMATIC,
	SAVE_STORIES_ALL,
} from "../../../common/constants.ts";
import KeepGamesBox, {
	KeepGamesBoxes,
	type KeepOption,
	useKeepTeams,
} from "./KeepGamesBox.tsx";
import { SCHOOL_TID_OFFSET } from "../../../common/college.ts";
import { useLocal } from "../../util/local.ts";
import {
	type BoxScoresForm,
	replaySeasonsTexts,
	replaysMatchOf,
} from "./keepForms.ts";

const FEATS_TITLE =
	"Any game with a statistical feat or a game winner/tyer. Slower sims: every game generates play-by-play to find out.";

// (Every pro game has a story whatever is picked: no slower sims.)
const FEATS_TITLE_STORIES =
	"Any game with a statistical feat or a game winner/tyer.";

const RECAP_TITLE =
	"The games on a night's recap: your school's and the Top 25's, up to 12 a night.";

const ALL_COLLEGE_TITLE = "Slower sims: every game generates play-by-play.";

const PROSPECTS_TITLE =
	"Games of the schools of the best prospects on the scouts' board (Draft Scouting), the week they're played.";

const parseTids = (value: string) => {
	try {
		const parsed = JSON.parse(value);
		return Array.isArray(parsed)
			? parsed.filter((x): x is number => typeof x === "number")
			: [];
	} catch {
		return [];
	}
};

type Option = {
	tid: number;
	label: string;
	title?: string;
	count?: KeepOption["count"];
};

// What Match box scores does with the box score rows that have no replay
// row of their own.
const MATCH_TITLE_PRO =
	"Copy the Save Old Box Scores picks and seasons here, once. All games: every team and the All-Star Game. Finals: all playoff games. Feats or clutch plays: Feats & game winners. Games with notes: no replays.";

const MATCH_TITLE_COLLEGE =
	"Copy the Save Old Box Scores picks and seasons here, once. All games: every school. Feats or clutch plays: Feats & game winners. Games with notes: no replays.";

const MATCH_TITLE_STORIES =
	"Copy the Save Old Box Scores picks and seasons here, once. Finals: all playoff games. Feats or clutch plays: Feats & game winners. Games with notes: no stories.";

const MATCH_TITLE_STORIES_COLLEGE =
	"Copy the Save Old Box Scores picks and seasons here, once. Feats or clutch plays: Feats & game winners. Games with notes: no stories.";

// Match box scores: the box score box to copy and how its rows map here.
type Match = {
	form: BoxScoresForm;
	title: string;
	// Box score kind key -> replay kind (sentinel).
	kindIds: Record<string, number>;
	// Every game: these.
	allIds: number[];
	yourIds: number[];
	// College: Top prospects' count, copied with its row.
	onProspects?: (value: string) => void;
};

const SEASONS_TITLE =
	"Past seasons its replays are kept, with their box scores. Blank: as long as the box score.";
const SEASONS_TITLE_STORIES =
	"Past seasons its stories are kept, with their box scores. Blank: as long as the box score.";

// One box: the whole-kind picks, then every team. Its picks round-trip as a
// JSON string of IDs (the jsonString setting type), their seasons as one of
// texts by ID (keepForms.ts).
const ReplaysBox = ({
	disabled,
	filter,
	heading,
	idPrefix,
	kinds,
	teams,
	value,
	onChange,
	seasonsValue,
	onSeasonsChange,
	seasonsTitle,
	match,
}: {
	disabled: boolean;
	filter?: boolean;
	heading?: string;
	idPrefix: string;
	kinds: Option[];
	teams: Option[];
	value: string;
	onChange: (value: string) => void;
	seasonsValue: string;
	onSeasonsChange: (value: string) => void;
	seasonsTitle: string;
	match?: Match;
}) => {
	const selected = parseTids(value);
	const selectedSet = new Set(selected);
	const seasons = replaySeasonsTexts(seasonsValue);

	const setTids = (tids: number[]) => {
		onChange(JSON.stringify([...tids].sort((a, b) => a - b)));
	};

	const toOption = (option: Option): KeepOption => ({
		id: String(option.tid),
		label: option.label,
		title: option.title,
		count: option.count,
	});

	return (
		<KeepGamesBox
			disabled={disabled}
			filter={filter}
			heading={heading}
			idPrefix={idPrefix}
			kinds={kinds.map(toOption)}
			teams={teams.map(toOption)}
			pickOf={(id) => (selectedSet.has(Number(id)) ? "all" : undefined)}
			onToggle={(id) => {
				const tid = Number(id);
				setTids(
					selectedSet.has(tid)
						? selected.filter((x) => x !== tid)
						: [...selected, tid],
				);
			}}
			seasons={seasons}
			onSeasons={(id, text) => {
				onSeasonsChange(JSON.stringify({ ...seasons, [id]: text }));
			}}
			seasonsTitle={seasonsTitle}
			onSelectAll={() =>
				setTids([
					...kinds.map((k) => k.tid).filter((tid) => selectedSet.has(tid)),
					...teams.map((t) => t.tid),
				])
			}
			onClear={() => setTids([])}
			clearDisabled={selected.length === 0}
			action={
				match ? (
					<button
						type="button"
						className="btn btn-secondary btn-sm"
						disabled={disabled}
						title={match.title}
						onClick={() => {
							const out = replaysMatchOf(match.form, {
								allIds: match.allIds,
								yourIds: match.yourIds,
								kindIds: match.kindIds,
								shownIds: new Set([...kinds, ...teams].map((x) => x.tid)),
							});
							setTids(out.tids);
							onSeasonsChange(JSON.stringify(out.seasons));
							if (match.onProspects && match.form.picks.topProspects) {
								match.onProspects(match.form.topProspects);
							}
						}}
					>
						Match box scores
					</button>
				) : undefined
			}
		/>
	);
};

// The "Auto-Save Replays" setting: the pro box (saveReplaysTids), and with
// the college level on, the college box beside it (collegeSaveReplaysTids).
// And with `stories`, "Auto-Save Stories" (saveStoriesTids,
// collegeSaveStoriesTids): the same picks, and every game.
const SaveReplaysTeams = ({
	stories = false,
	disabled,
	value,
	onChange,
	collegeValue,
	onCollegeChange,
	seasonsValue,
	onSeasonsChange,
	collegeSeasonsValue,
	onCollegeSeasonsChange,
	prospectsValue,
	onProspectsChange,
	nationalName,
	secondName,
	boxScores,
	collegeBoxScores,
}: {
	stories?: boolean;
	disabled: boolean;
	value: string;
	onChange: (value: string) => void;
	collegeValue: string | undefined;
	onCollegeChange: (value: string) => void;
	seasonsValue: string | undefined;
	onSeasonsChange: (value: string) => void;
	collegeSeasonsValue: string | undefined;
	onCollegeSeasonsChange: (value: string) => void;
	prospectsValue: string | undefined;
	onProspectsChange: (value: string) => void;
	nationalName: string | undefined;
	secondName: string | undefined;
	// Save Old Box Scores' boxes, as the form has them now.
	boxScores: BoxScoresForm;
	collegeBoxScores: BoxScoresForm;
}) => {
	const { teams, schools, showCollege } = useKeepTeams();
	const { userSid, userTids } = useLocal(["userSid", "userTids"]);

	const seasonsTitle = stories ? SEASONS_TITLE_STORIES : SEASONS_TITLE;

	const proBox = (
		<ReplaysBox
			disabled={disabled}
			heading={showCollege ? "Pro" : undefined}
			idPrefix={stories ? "saveStories" : "saveReplays"}
			kinds={[
				...(stories ? [{ tid: SAVE_STORIES_ALL, label: "All games" }] : []),
				{ tid: SAVE_REPLAYS_ALL_PLAYOFFS, label: "All playoff games" },
				// (It has no story: saveRecapReels.ts.)
				...(stories
					? []
					: [{ tid: SAVE_REPLAYS_ALL_STAR, label: "All-Star Game" }]),
				{
					tid: SAVE_REPLAYS_DRAMATIC,
					label: "Feats & game winners",
					title: stories ? FEATS_TITLE_STORIES : FEATS_TITLE,
				},
			]}
			teams={teams}
			value={value}
			onChange={onChange}
			seasonsValue={seasonsValue ?? "{}"}
			onSeasonsChange={onSeasonsChange}
			seasonsTitle={seasonsTitle}
			match={{
				form: boxScores,
				title: stories ? MATCH_TITLE_STORIES : MATCH_TITLE_PRO,
				kindIds: {
					playoffs: SAVE_REPLAYS_ALL_PLAYOFFS,
					finals: SAVE_REPLAYS_ALL_PLAYOFFS,
					playerFeat: SAVE_REPLAYS_DRAMATIC,
					clutchPlays: SAVE_REPLAYS_DRAMATIC,
					allStar: SAVE_REPLAYS_ALL_STAR,
				},
				allIds: stories
					? [SAVE_STORIES_ALL]
					: [SAVE_REPLAYS_ALL_STAR, ...teams.map((t) => t.tid)],
				yourIds: userTids,
			}}
		/>
	);

	if (!showCollege) {
		return proBox;
	}

	const secondKind =
		secondName && secondName.trim() !== ""
			? [{ tid: COLLEGE_SAVE_REPLAYS_SECOND, label: secondName }]
			: [];

	return (
		<KeepGamesBoxes>
			{proBox}
			<ReplaysBox
				disabled={disabled}
				filter
				heading="College"
				idPrefix={stories ? "collegeSaveStories" : "collegeSaveReplays"}
				kinds={[
					...(stories
						? [
								{
									tid: COLLEGE_SAVE_STORIES_RECAP,
									label: "Nightly recap games",
									title: RECAP_TITLE,
								},
								{
									tid: SAVE_STORIES_ALL,
									label: "All games",
									title: ALL_COLLEGE_TITLE,
								},
							]
						: []),
					{
						tid: COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS,
						label: "Conference tournaments",
					},
					{
						tid: COLLEGE_SAVE_REPLAYS_NATIONAL,
						label: nationalName || "National Tournament",
					},
					...secondKind,
					{ tid: COLLEGE_SAVE_REPLAYS_EVENTS, label: "Events" },
					{
						tid: COLLEGE_SAVE_REPLAYS_DRAMATIC,
						label: "Feats & game winners",
						title: FEATS_TITLE,
					},
					{
						tid: COLLEGE_SAVE_REPLAYS_PROSPECTS,
						label: "Top prospects' games",
						title: PROSPECTS_TITLE,
						count: {
							before: "Top",
							after: "prospects' games",
							value: prospectsValue ?? "10",
							onChange: onProspectsChange,
						},
					},
				]}
				teams={schools}
				value={collegeValue ?? "[]"}
				onChange={onCollegeChange}
				seasonsValue={collegeSeasonsValue ?? "{}"}
				onSeasonsChange={onCollegeSeasonsChange}
				seasonsTitle={seasonsTitle}
				match={{
					form: collegeBoxScores,
					title: stories ? MATCH_TITLE_STORIES_COLLEGE : MATCH_TITLE_COLLEGE,
					kindIds: {
						confTourney: COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS,
						ncaa: COLLEGE_SAVE_REPLAYS_NATIONAL,
						nit: COLLEGE_SAVE_REPLAYS_SECOND,
						event: COLLEGE_SAVE_REPLAYS_EVENTS,
						playerFeat: COLLEGE_SAVE_REPLAYS_DRAMATIC,
						clutchPlays: COLLEGE_SAVE_REPLAYS_DRAMATIC,
						topProspects: COLLEGE_SAVE_REPLAYS_PROSPECTS,
					},
					allIds: stories ? [SAVE_STORIES_ALL] : schools.map((t) => t.tid),
					yourIds: userSid === undefined ? [] : [SCHOOL_TID_OFFSET + userSid],
					onProspects: onProspectsChange,
				}}
			/>
		</KeepGamesBoxes>
	);
};

export default SaveReplaysTeams;
