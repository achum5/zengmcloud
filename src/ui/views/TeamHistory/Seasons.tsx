import { RecordAndPlayoffs } from "../../components/RecordAndPlayoffs.tsx";
import type { View } from "../../../common/types.ts";

const Seasons = ({
	gmWord = "GM",
	history,
	noLinks,
	userSeasons,
}: Pick<View<"teamHistory">, "history" | "userSeasons"> & {
	// "coach" on a school's page.
	gmWord?: string;
	// (A quick look's - see LinkPreview.)
	noLinks?: boolean;
}) => {
	const userSeasonsSet = new Set(userSeasons);

	const numTeamNames = new Set(
		history.map((h) => h.name).filter((name) => name !== undefined),
	).size;

	let prevName = numTeamNames === 1 ? history[0]!.name : undefined;
	const historySeasons = history.map((h, i) => {
		const recordAndPlayoffs = (
			<RecordAndPlayoffs
				abbrev={h.abbrev}
				cid={h.cid}
				className={
					h.playoffRoundsWon === h.numPlayoffRounds ? "fw-bold" : undefined
				}
				lost={h.lost}
				noLinks={noLinks}
				otl={h.otl}
				roundsWonText={h.roundsWonText}
				roundsWonPage={h.roundsWonPage}
				season={h.season}
				tid={h.tid}
				tied={h.tied}
				won={h.won}
			/>
		);

		let newName;
		if (h.name && prevName !== h.name) {
			newName = h.name;
			// eslint-disable-next-line react-hooks/immutability -- https://github.com/react/react/issues/31569
			prevName = h.name;
		}

		// If a team was inactive for some number of seasons, add some vertical space in the gap
		const gap = i > 0 && h.season + 1 < history[i - 1]!.season;

		return (
			<div key={h.season} className={gap && !newName ? "mt-2" : undefined}>
				{newName ? (
					<h4 className={i > 0 ? "mt-2" : undefined}>{newName}</h4>
				) : null}
				<div>
					{userSeasonsSet.has(h.season) ? (
						<span
							className="table-info legend-square me-1"
							title={`You were the ${gmWord}`}
						/>
					) : null}
					{recordAndPlayoffs}
				</div>
			</div>
		);
	});

	return (
		<>
			{historySeasons}
			{userSeasons.length > 0 && !noLinks ? (
				<p className="mt-2 text-body-secondary">
					Seasons when you were the {gmWord} are prefixed{" "}
					<span className="text-nowrap">
						with <span className="table-info legend-square" />
					</span>
				</p>
			) : null}
		</>
	);
};

export default Seasons;
