import DraftClass from "./DraftClass.tsx";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import type { View } from "../../../common/types.ts";
import { MoreLinks } from "../../components/MoreLinks.tsx";
import { useLocal } from "../../util/local.ts";

// One draft class at a time, picked in the year dropdown, with every
// prospect's full detail (Alex, 2026-12-08).
const DraftScouting = ({
	collegeLevel,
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
			<DraftClass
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
