import { bySport } from "../../../common/sportFunctions.ts";
import KeepGamesBox, {
	KeepGamesBoxes,
	type KeepOption,
	useKeepTeams,
} from "./KeepGamesBox.tsx";
import type { BoxScoresForm } from "./keepForms.ts";

const PROSPECTS_TITLE =
	"Games of the schools of the best prospects on the scouts' board (Draft Scouting), the week they're played.";

const SEASONS_TITLE =
	"Past seasons its box scores are kept. Blank: every season.";

// One box (Pro or College) of Save Old Box Scores.
const BoxScoresBox = ({
	disabled,
	filter,
	heading,
	idPrefix,
	kinds,
	teams,
	value,
	onChange,
}: {
	disabled: boolean;
	filter?: boolean;
	heading?: string;
	idPrefix: string;
	kinds: KeepOption[];
	teams: KeepOption[];
	value: BoxScoresForm;
	onChange: (value: BoxScoresForm) => void;
}) => {
	const teamIds = new Set(teams.map((t) => t.id));
	const pickedTeams = Object.keys(value.picks).filter((id) => teamIds.has(id));

	return (
		<KeepGamesBox
			disabled={disabled}
			filter={filter}
			heading={heading}
			idPrefix={idPrefix}
			kinds={kinds}
			teams={teams}
			pickOf={(id) => value.picks[id]}
			onToggle={(id) => {
				const picks = { ...value.picks };
				if (picks[id]) {
					delete picks[id];
				} else {
					picks[id] = "all";
				}
				onChange({ ...value, picks });
			}}
			seasons={value.seasons}
			onSeasons={(id, text) => {
				onChange({ ...value, seasons: { ...value.seasons, [id]: text } });
			}}
			seasonsTitle={SEASONS_TITLE}
			seasonsPlaceholder="All"
			onSelectAll={() => {
				const picks = { ...value.picks };
				for (const t of teams) {
					picks[t.id] = "all";
				}
				onChange({ ...value, picks });
			}}
			onClear={() => {
				const picks = { ...value.picks };
				for (const id of pickedTeams) {
					delete picks[id];
				}
				onChange({ ...value, picks });
			}}
			clearDisabled={pickedTeams.length === 0}
		/>
	);
};

// The "Save Old Box Scores" setting: the pro box (saveOldBoxScores), and
// with the college level on, the college box beside it
// (collegeSaveOldBoxScores), as Auto-Save Replays.
const SaveBoxScoresTeams = ({
	disabled,
	value,
	onChange,
	collegeValue,
	onCollegeChange,
	nationalName,
	secondName,
}: {
	disabled: boolean;
	value: BoxScoresForm;
	onChange: (value: BoxScoresForm) => void;
	collegeValue: BoxScoresForm;
	onCollegeChange: (value: BoxScoresForm) => void;
	nationalName: string | undefined;
	secondName: string | undefined;
}) => {
	const { teams, schools, showCollege } = useKeepTeams();

	const toOption = (t: { tid: number; label: string }): KeepOption => ({
		id: String(t.tid),
		label: t.label,
	});

	const clutch = bySport({
		baseball: false,
		basketball: true,
		football: false,
		hockey: false,
	});

	const proBox = (
		<BoxScoresBox
			disabled={disabled}
			heading={showCollege ? "Pro" : undefined}
			idPrefix="saveOldBoxScores"
			kinds={[
				{ id: "games", label: "All games" },
				{ id: "-1", label: "Your team's games" },
				{ id: "note", label: "Games with notes" },
				{ id: "playoffs", label: "Playoff games" },
				{ id: "finals", label: "Finals games" },
				{ id: "playerFeat", label: "Games with statistical feats" },
				...(clutch
					? [{ id: "clutchPlays", label: "Games with clutch plays" }]
					: []),
				{ id: "allStar", label: "All-Star Game" },
			]}
			teams={teams.map(toOption)}
			value={value}
			onChange={onChange}
		/>
	);

	if (!showCollege) {
		return proBox;
	}

	return (
		<KeepGamesBoxes>
			{proBox}
			<BoxScoresBox
				disabled={disabled}
				filter
				heading="College"
				idPrefix="collegeSaveOldBoxScores"
				kinds={[
					{ id: "games", label: "All games" },
					{ id: "-1", label: "Your school's games" },
					{ id: "note", label: "Games with notes" },
					{ id: "confTourney", label: "Conference tournaments" },
					{ id: "ncaa", label: nationalName || "National Tournament" },
					...(secondName && secondName.trim() !== ""
						? [{ id: "nit", label: secondName }]
						: []),
					{ id: "event", label: "Events" },
					{ id: "playerFeat", label: "Games with statistical feats" },
					{ id: "clutchPlays", label: "Games with clutch plays" },
					{
						id: "topProspects",
						label: "Top prospects' games",
						title: PROSPECTS_TITLE,
						count: {
							before: "Top",
							after: "prospects' games",
							value: collegeValue.topProspects,
							onChange: (topProspects) =>
								onCollegeChange({ ...collegeValue, topProspects }),
						},
					},
				]}
				teams={schools.map(toOption)}
				value={collegeValue}
				onChange={onCollegeChange}
			/>
		</KeepGamesBoxes>
	);
};

export default SaveBoxScoresTeams;
