import type { View } from "../../../common/types.ts";
import { ChampionshipBanner } from "../../components/ChampionshipBanner.tsx";
import HideableSection from "../../components/HideableSection.tsx";
import { helpers } from "../../util/helpers.ts";
import {
	BannerPicture,
	firstOfSeveral,
	honorBanner,
	type TeamBanners,
} from "../../components/TeamBanners.tsx";

export const Championships = ({
	banners,
	history,
	school,
}: Pick<View<"teamHistory">, "history"> & {
	banners?: TeamBanners | null;
	// A school's national titles.
	school?: boolean;
}) => {
	const championshipRows = history.filter(
		(row) => row.playoffRoundsWon === row.numPlayoffRounds,
	);

	const count = championshipRows.length;

	return (
		<HideableSection
			title={helpers.plural(
				`${count} ${school ? "National Title" : "Championship"}`,
				count,
			)}
			titleKeyOverride="Championships"
		>
			{count === 0 ? (
				<p>None</p>
			) : (
				<div
					className="d-flex align-items-start gap-2 overflow-auto mb-3"
					// (Hidden till it's known whether they're in a style of the team's own.)
					style={{ visibility: banners === undefined ? "hidden" : undefined }}
				>
					{championshipRows.map((row) => {
						// (In the team's own style, if it has one.)
						const face = honorBanner(banners, "title", row.season);
						return (
							<a
								href={helpers.leagueUrl([
									"roster",
									`${row.abbrev}_${row.tid}`,
									row.season,
								])}
								key={row.season}
							>
								{banners && face ? (
									<BannerPicture
										b={banners}
										className="flex-shrink-0"
										face={face}
										// (As tall as the game's own; one title alone of a style
										// that hangs several to a banner.)
										cut={firstOfSeveral(banners, "title")}
										height={115}
										title={String(row.season)}
									/>
								) : (
									<ChampionshipBanner
										className="flex-shrink-0"
										hideRope
										hideText
										season={row.season}
										style={{ width: 90 }}
										t={{
											colors: row.colors,
											imgURLSmall: row.imgURLSmall,
										}}
									/>
								)}
							</a>
						);
					})}
				</div>
			)}
		</HideableSection>
	);
};
