import DraftClass from "./DraftClass.tsx";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import type { View } from "../../../common/types.ts";
import { DraftBoard, useDraftBoard } from "../../components/DraftBoard.tsx";
import { MoreLinks } from "../../components/MoreLinks.tsx";
import { useLocal } from "../../util/local.ts";

// One draft class at a time, picked in the year dropdown, with every
// prospect's full detail (Alex, 2026-12-08).
const DraftScouting = ({
	collegeLevel,
	draftBoard,
	draftYears,
	fantasyDraft,
	players,
	ratingKeys,
	season,
	statsSeason,
}: View<"draftScouting">) => {
	const { challengeNoRatings, draftType, godMode } = useLocal([
		"challengeNoRatings",
		"draftType",
		"godMode",
	]);

	const board = useDraftBoard(draftBoard);
	const noDraft = draftType === "freeAgents";

	useTitleBar({
		title: !noDraft ? "Draft Scouting" : "Upcoming Prospects",
		dropdown: {
			fields: [
				{
					key: "season",
					label: "Draft class",
					options: draftYears.map((year) => ({
						key: year,
						label: String(year),
					})),
					value: season,
					// Classes are listed oldest first.
					buttons: "forward",
				},
			],
			view: "draftScouting",
		},
	});

	return (
		<>
			<MoreLinks type="draft" page="draft_scouting" draftType={draftType} />
			<DraftBoard
				{...board}
				challengeNoRatings={challengeNoRatings}
				season={season}
				rankable={players.map(({ ovr, pot, skills, pos, ...p }) => ({
					...p,
					ratings: { ovr, pot, skills, pos },
					draftYear: season,
				}))}
			/>
			<DraftClass
				board={draftBoard ? board : undefined}
				challengeNoRatings={challengeNoRatings}
				collegeLevel={collegeLevel}
				fantasyDraft={fantasyDraft}
				godMode={godMode}
				players={players}
				ratingKeys={ratingKeys}
				season={season}
				statsSeason={statsSeason}
			/>
		</>
	);
};

export default DraftScouting;
