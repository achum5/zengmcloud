import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { bannerColors, brandVars } from "../TeamBanner.tsx";
import { useLocal } from "../../util/local.ts";
import { schoolTid } from "../../../common/college.ts";
import { SeasonSummaryTop } from "../../views/History.tsx";
import type { LinkPreviewSeasonCard } from "../../../common/linkPreview.ts";

// A SEASON AT A GLANCE (a link's quick look, see LinkPreview): its champion
// on its colors with the finals, then the top of its Season Summary, as the
// page has it - finals awards, best records, the season's awards.
export const SeasonCard = ({ s }: { s: LinkPreviewSeasonCard }) => {
	const { champ, finals } = s;
	const local = useLocal(["college", "schoolSid", "userTid"]);
	// (As the page: the user's own team marked.)
	const userTid = s.college
		? local.schoolSid === undefined
			? -1
			: schoolTid(local.schoolSid)
		: local.userTid;
	return (
		<>
			<div className="lp-band lp-band-1" style={brandVars(champ?.colors)}>
				{champ ? (
					<TeamLogoInline
						imgURL={champ.imgURL}
						imgURLSmall={champ.imgURLSmall}
						includePlaceholderIfNoLogo
						on={bannerColors(champ.colors).bg}
						size={44}
					/>
				) : null}
				<div className="lp-band-words">
					<div className="lp-kicker">
						{s.season}
						{s.college ? " college" : ""} {champ ? "champions" : "season"}
					</div>
					<div className="lp-title">
						{champ ? `${champ.region} ${champ.name}` : "Season Summary"}
					</div>
					{champ ? (
						<div className="lp-band-sub">
							{[
								finals
									? `Beat ${finals.opp} ${finals.won}-${finals.lost} in the finals`
									: undefined,
								champ.record,
							]
								.filter(Boolean)
								.join(" · ")}
						</div>
					) : null}
				</div>
			</div>
			<div className="lp-player-body lp-page">
				<SeasonSummaryTop
					awards={s.summary.awards}
					champ={s.summary.champ}
					college={local.college || s.college}
					collegeLevel={s.college}
					confs={s.summary.confs}
					linked={false}
					season={s.season}
					showChamp={false}
					userTid={userTid}
				/>
			</div>
		</>
	);
};
