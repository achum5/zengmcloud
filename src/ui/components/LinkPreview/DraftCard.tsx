import { brandVars } from "../TeamBanner.tsx";
import { Face } from "./parts.tsx";
import type { LinkPreviewDraftCard } from "../../../common/linkPreview.ts";

// A DRAFT CLASS AT A GLANCE (a link's quick look, see LinkPreview): the first
// pick on his team's colors, the next picks across.

// "Kon Knueppel" -> "Knueppel".
const lastName = (name: string) => {
	const i = name.indexOf(" ");
	return i > 0 ? name.slice(i + 1) : name;
};

export const DraftCard = ({ d }: { d: LinkPreviewDraftCard }) => {
	const { first } = d;
	return (
		<>
			<div
				className="lp-band lp-band-1 lp-band-player"
				style={brandVars(first?.team?.colors)}
			>
				{first?.pid !== undefined ? (
					<Face pid={first.pid} season={d.season} className="lp-big-face" />
				) : null}
				<div className="lp-band-words">
					<div className="lp-kicker">
						{d.season} draft{first ? ` · ${first.label}` : ""}
					</div>
					<div className="lp-title">{first?.name ?? "Draft"}</div>
					<div className="lp-band-sub">
						{[first?.sub, `${d.numPicks} picks`].filter(Boolean).join(" · ")}
					</div>
				</div>
			</div>
			{d.picks.length > 0 ? (
				<div className="lp-five">
					{d.picks.map((p) => (
						<div key={p.pid} className="lp-five-man">
							{p.pid !== undefined ? (
								<Face pid={p.pid} season={d.season} className="lp-five-face" />
							) : null}
							<div className="lp-five-name">{lastName(p.name)}</div>
							<div className="lp-five-sub">{p.label}</div>
							{p.sub ? <div className="lp-five-sub">{p.sub}</div> : null}
						</div>
					))}
				</div>
			) : null}
		</>
	);
};
