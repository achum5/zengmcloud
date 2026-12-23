import { useMemo, useState } from "react";
import { linkifyRecap, type RecapLink } from "../../util/linkifyRecap.ts";
import { Markdown } from "../Markdown.tsx";
import { Logo } from "./GameCard.tsx";
import { useHubTeam } from "./hubTeams.ts";
import { byTeam, parseStory } from "./storyParts.ts";

// A GAME'S STORY ON ITS BOX SCORE: the headline and its first paragraph,
// the whole game in a few sentences. Behind Show more (Alex), the rest of
// the story and its closing parts (see worker/util/recapWire.ts: a "### "
// heading each, a team's line led by its name) side by side, a team a
// column. Words only: the leaders are in the score banner over it, the
// plays with the play-by-play (see TopPlays). A note written in by hand
// reads the same way, as far as it has the parts.

export const GameStory = ({
	boxScore,
	links,
	order,
}: {
	boxScore: any;
	links: RecapLink[];
	// The teams as the score shows them, left to right.
	order: [number, number];
}) => {
	const teamOf = useHubTeam();
	const [open, setOpen] = useState(false);
	const story = useMemo(() => parseStory(boxScore.note ?? ""), [boxScore.note]);
	if (!story) {
		return null;
	}
	const link = (md: string) =>
		links.length > 0 ? linkifyRecap(md, links) : md;
	const teams = order.map((tid) =>
		boxScore.teams.find((t: any) => t.tid === tid),
	);
	const names = teams.map((t: any) => t?.name ?? "");
	const partOf = (title: string) => story.parts.find((x) => x.title === title);
	const rows = [
		["Takeaway", byTeam(partOf("Takeaways"), names)],
		["Up next", byTeam(partOf("Up next"), names)],
	] as const;
	const ones = ["Key moment", "Key stat"]
		.map((title) => [title, partOf(title)?.lines.join(" ")] as const)
		.filter(([, text]) => text);
	return (
		<div className="gs">
			<div className="recap-headline">
				<Markdown>{link(story.headline)}</Markdown>
			</div>
			{story.lede ? (
				<div className="recap-body">
					<Markdown>{link(story.lede)}</Markdown>
				</div>
			) : null}
			{!open ? (
				<button
					type="button"
					className="recap-more"
					onClick={() => setOpen(true)}
				>
					Show more
					<span className="tb-caret" />
				</button>
			) : null}
			{open && story.more ? (
				<div className="recap-body gs-more">
					<Markdown>{link(story.more)}</Markdown>
				</div>
			) : null}
			{open && (rows.some(([, by]) => by.some(Boolean)) || ones.length > 0) ? (
				<div className="gs-close">
					<span />
					{teams.map((t: any, i: number) => (
						<span key={i} className="gs-close-team">
							<Logo url={teamOf(order[i]!)?.imgURL} size={18} />
							{t?.name}
						</span>
					))}
					{rows.map(([label, by]) =>
						by.some(Boolean) ? (
							<div key={label} className="gs-close-row">
								<span className="gs-close-label">{label}</span>
								{by.map((text, i) => (
									<div key={i} className="gs-close-cell">
										{text ? <Markdown>{link(text)}</Markdown> : null}
									</div>
								))}
							</div>
						) : null,
					)}
					{ones.map(([label, text]) => (
						<div key={label} className="gs-close-row gs-close-one">
							<span className="gs-close-label">{label}</span>
							<div className="gs-close-cell">
								<Markdown>{link(text!)}</Markdown>
							</div>
						</div>
					))}
				</div>
			) : null}
		</div>
	);
};
