import {
	COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS,
	COLLEGE_SAVE_REPLAYS_DRAMATIC,
	COLLEGE_SAVE_REPLAYS_EVENTS,
	COLLEGE_SAVE_REPLAYS_NATIONAL,
	COLLEGE_SAVE_REPLAYS_PROSPECTS,
	COLLEGE_SAVE_REPLAYS_SECOND,
	SAVE_REPLAYS_ALL_PLAYOFFS,
	SAVE_REPLAYS_ALL_STAR,
	SAVE_REPLAYS_DRAMATIC,
} from "../../../common/constants.ts";
import KeepGamesBox, {
	KeepGamesBoxes,
	type KeepOption,
	useKeepTeams,
} from "./KeepGamesBox.tsx";
import { replaySeasonsTexts } from "./keepForms.ts";

const FEATS_TITLE =
	"Any game with a statistical feat or a game winner/tyer. Slower sims: every game generates play-by-play to find out.";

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

const SEASONS_TITLE =
	"Past seasons its replays are kept, with their box scores. Blank: as long as the box score.";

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
			seasonsTitle={SEASONS_TITLE}
			onSelectAll={() =>
				setTids([
					...kinds.map((k) => k.tid).filter((tid) => selectedSet.has(tid)),
					...teams.map((t) => t.tid),
				])
			}
			onClear={() => setTids([])}
			clearDisabled={selected.length === 0}
		/>
	);
};

// The "Auto-Save Replays" setting: the pro box (saveReplaysTids), and with
// the college level on, the college box beside it (collegeSaveReplaysTids).
const SaveReplaysTeams = ({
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
}: {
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
}) => {
	const { teams, schools, showCollege } = useKeepTeams();

	const proBox = (
		<ReplaysBox
			disabled={disabled}
			heading={showCollege ? "Pro" : undefined}
			idPrefix="saveReplays"
			kinds={[
				{ tid: SAVE_REPLAYS_ALL_PLAYOFFS, label: "All playoff games" },
				{ tid: SAVE_REPLAYS_ALL_STAR, label: "All-Star Game" },
				{
					tid: SAVE_REPLAYS_DRAMATIC,
					label: "Feats & game winners",
					title: FEATS_TITLE,
				},
			]}
			teams={teams}
			value={value}
			onChange={onChange}
			seasonsValue={seasonsValue ?? "{}"}
			onSeasonsChange={onSeasonsChange}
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
				idPrefix="collegeSaveReplays"
				kinds={[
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
			/>
		</KeepGamesBoxes>
	);
};

export default SaveReplaysTeams;
