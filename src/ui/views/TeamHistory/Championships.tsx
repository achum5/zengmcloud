import type { View } from "../../../common/types.ts";
import { ChampionshipBanner } from "../../components/ChampionshipBanner.tsx";
import HideableSection from "../../components/HideableSection.tsx";
import { helpers } from "../../util/helpers.ts";
import {
	BannerPicture,
	honorBanner,
	honorBanners,
	honorsPer,
	useBannerScale,
	type TeamBanners,
} from "../../components/TeamBanners.tsx";

export const Championships = ({
	banners,
	history,
}: Pick<View<"teamHistory">, "history"> & {
	banners?: TeamBanners | null;
}) => {
	const championshipRows = history.filter(
		(row) => row.playoffRoundsWon === row.numPlayoffRounds,
	);

	const count = championshipRows.length;

	// (Banners at their real sizes, as big as fit two to a row on a phone.)
	const { ref: wallRef, pxPerFt } = useBannerScale();

	// A style with several titles to a banner: them as they hang (and any
	// it doesn't hang on its own).
	const grouped = banners && honorsPer(banners, "title") > 1 ? banners : null;
	const seasons = new Set(championshipRows.map((row) => row.season));
	const hung = new Set(
		(grouped?.looks.honors ?? [])
			.filter((h) => h.kind === "title" && seasons.has(h.season))
			.map((h) => h.season),
	);

	return (
		<HideableSection
			title={helpers.plural(`${count} Championship`, count)}
			titleKeyOverride="Championships"
		>
			{count === 0 ? (
				<p>None</p>
			) : (
				<div
					ref={wallRef}
					className="d-flex flex-wrap align-items-start mb-3"
					// (Hidden till it's known whether they're in a style of the team's own.)
					style={{
						visibility: banners === undefined ? "hidden" : undefined,
						gap: 12,
					}}
				>
					{grouped
						? honorBanners(grouped, "title", seasons).map((face, i) => (
								<BannerPicture
									key={i}
									b={grouped}
									face={face}
									pxPerFt={pxPerFt}
								/>
							))
						: null}
					{championshipRows.map((row) => {
						if (grouped && hung.has(row.season)) {
							return null;
						}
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
										pxPerFt={pxPerFt}
										title={String(row.season)}
									/>
								) : (
									<ChampionshipBanner
										className="flex-shrink-0"
										hideRope
										maxWidth={6 * pxPerFt}
										season={row.season}
										style={{ width: 6 * pxPerFt }}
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
