import { useEffect, useMemo, useState } from "react";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { useLocal } from "../util/local.ts";
import type { View } from "../../common/types.ts";
import { CARD_TIERS } from "../../common/cardTiers.ts";
import { CARD_KINDS } from "../../common/cardKinds.ts";
import {
	CardTile,
	CardViewer,
	cardKey,
	cardVersion,
	type CardNoLook,
} from "../components/PlayerTradingCards.tsx";

// A season's set: every player's card for it, rarest first, then its other
// cards (awards, team leaders, milestones, big games, big seasons, the
// playoffs, farewells, the draft, traded players). Filter by version or
// kind; tap a card to see it big.

const PAGE = 60;

const VERSIONS = [
	...CARD_TIERS.map((tier) => ({ id: tier.id as string, label: tier.label })),
	...CARD_KINDS.map((kind) => ({ id: kind.id as string, label: kind.label })),
];

const caption = (card: CardNoLook) =>
	[`${card.first} ${card.last}`, cardVersion(card)].filter(Boolean).join(" · ");

const CardSet = ({ cards, season, seasons, team }: View<"cardSet">) => {
	useTitleBar({
		title: "Trading Cards",
		dropdown: {
			fields: [
				{
					key: "team",
					options: { type: "teams", all: true },
					value: team,
				},
				{
					key: "season",
					label: "Season",
					options: seasons.map((season) => ({
						key: season,
						label: String(season),
					})),
					value: season,
				},
			],
			view: "cardSet",
		},
	});

	const { tradingCards } = useLocal(["tradingCards"]);
	const [version, setVersion] = useState("all");
	const [shown, setShown] = useState(PAGE);
	const [open, setOpen] = useState<CardNoLook | undefined>();

	useEffect(() => {
		setShown(PAGE);
	}, [season, team, version]);

	const counts = useMemo(() => {
		const counts = new Map<string, number>();
		for (const card of cards) {
			const id = card.tier?.id ?? "base";
			counts.set(id, (counts.get(id) ?? 0) + 1);
		}
		return counts;
	}, [cards]);

	const filtered =
		version === "all"
			? cards
			: cards.filter((card) => (card.tier?.id ?? "base") === version);

	if (!tradingCards) {
		return (
			<p>
				Trading cards are off in <a href="/settings">Global Settings</a>.
			</p>
		);
	}
	if (cards.length === 0) {
		return <p>No cards yet this season.</p>;
	}

	const phone = window.innerWidth < 576;
	const width = phone ? Math.floor((window.innerWidth - 32 - 16) / 3) : 150;

	const chip = (id: string, label: string, count: number) => (
		<button
			key={id}
			type="button"
			className={`btn btn-sm ${version === id ? "btn-primary" : "btn-light border"}`}
			onClick={() => {
				setVersion(id);
			}}
		>
			{label} <span className="opacity-75">{count}</span>
		</button>
	);

	return (
		<>
			<div className="trading-card-chips">
				{chip("all", "All", cards.length)}
				{VERSIONS.filter((v) => counts.has(v.id)).map((v) =>
					chip(v.id, v.label, counts.get(v.id)!),
				)}
			</div>
			<div className="trading-card-grid">
				{filtered.slice(0, shown).map((card) => (
					<CardTile
						key={cardKey(card)}
						card={card}
						caption={caption(card)}
						width={width}
						onOpen={() => {
							setOpen(card);
						}}
					/>
				))}
			</div>
			{filtered.length > shown ? (
				<button
					type="button"
					className="btn btn-secondary mt-3"
					onClick={() => {
						setShown((n) => n + PAGE);
					}}
				>
					Show more ({filtered.length - shown})
				</button>
			) : null}
			{open ? (
				<CardViewer
					card={open}
					caption={`${caption(open)} · ${open.season}`}
					onClose={() => {
						setOpen(undefined);
					}}
				/>
			) : null}
		</>
	);
};

export default CardSet;
