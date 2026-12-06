import { Fragment } from "react/jsx-runtime";
import type { PlayerAward } from "../../../common/types.ts";
import { helpers } from "../../util/helpers.ts";
import { formatPlayerAwardName } from "../../../common/awards.ts";
import { collegeAwardShort } from "../../../common/college.ts";
import { collegeAwardTypeShown } from "../../../common/collegeBrands.ts";
import { useLocal } from "../../util/local.ts";

const getAwardText = (award: PlayerAward) => {
	if (award.type === "All-Star") {
		return "AS";
	}

	if (award.type !== undefined) {
		// (A college award, by its name on his list.)
		const college = collegeAwardShort(award.type);
		if (college) {
			return college.text;
		}
		throw new Error("Should never happen");
	}

	return `${award.shortName}${award.numTeams === 1 ? "" : award.numTeams !== undefined ? award.rank : `-${award.rank}`}`;
};

const SeasonAwards = ({
	awards,
	season,
}: {
	awards: PlayerAward[];
	season: number;
}) => {
	const { collegeBrands } = useLocal(["collegeBrands"]);
	if (awards.length === 0) {
		return;
	}

	return (
		<>
			{awards.map((award, i) => {
				if (award.type === "All-Star") {
					return (
						<Fragment key={i}>
							{i > 0 ? "," : undefined}
							<a
								href={helpers.leagueUrl(["all_star", "teams", season])}
								title={award.type}
							>
								{getAwardText(award)}
							</a>
						</Fragment>
					);
				}

				if (award.type !== undefined) {
					const college = collegeAwardShort(award.type);
					if (!college) {
						return;
					}
					return (
						<Fragment key={i}>
							{i > 0 ? "," : undefined}
							<a
								href={helpers.leagueUrl(["history", season, "college"])}
								className={college.winner ? "fw-bold" : undefined}
								title={collegeAwardTypeShown(collegeBrands, award.type)}
							>
								{college.text}
							</a>
						</Fragment>
					);
				}

				const className =
					award.numTeams === undefined && award.rank === 1
						? "fw-bold"
						: undefined;
				return (
					<Fragment key={i}>
						{i > 0 ? "," : undefined}
						<a
							href={helpers.leagueUrl(["award_races", season])}
							className={className}
							title={formatPlayerAwardName(award, {
								includeIndividualRank: true,
							})}
						>
							{getAwardText(award)}
						</a>
					</Fragment>
				);
			})}
		</>
	);
};

export const wrappedSeasonAwards = ({
	awards = [],
	season,
}: {
	awards: PlayerAward[] | undefined;
	season: number;
}) => {
	const searchValue = awards.map(getAwardText).join(" ");
	const sortValue = awards.length;
	return {
		value: <SeasonAwards awards={awards} season={season} />,
		searchValue,
		sortValue,
	};
};
