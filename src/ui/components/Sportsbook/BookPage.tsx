import clsx from "clsx";
import type { MouseEvent, ReactNode } from "react";
import type { BetSlip } from "./betSlip.ts";
import { BetSlipCard, PhoneBetSlip } from "./BetSlipCard.tsx";

// A page of the book, with the slip beside it.

// `picture`: over the slip, or on a narrow screen over the page (`watching`: a
// game, not only the way to one).
export const BookPage = ({
	children,
	picture,
	slip,
	wallet,
	watching,
}: {
	children: ReactNode;
	picture?: ReactNode;
	slip: BetSlip;
	wallet: { balance: number; canBet: boolean };
	watching?: boolean;
}) => (
	<div
		className={clsx(
			"sb",
			(wallet.canBet || picture) && "sb-with-side",
			watching && "sb-watching",
		)}
	>
		<div className="sb-main">{children}</div>
		{wallet.canBet || picture ? (
			<div className="sb-side">
				{picture ? <div className="sb-picture">{picture}</div> : null}
				{wallet.canBet ? (
					<BetSlipCard balance={wallet.balance} slip={slip} />
				) : null}
			</div>
		) : null}
		{wallet.canBet ? (
			<PhoneBetSlip balance={wallet.balance} slip={slip} />
		) : null}
	</div>
);

type Tab<Key extends string> = {
	key: Key;
	text: string;
	count?: number;
	href?: string;
	title?: string;
};

export const BookTabs = <Key extends string>({
	onPick,
	tab,
	tabs,
}: {
	onPick: (tab: Tab<Key>) => void;
	tab: Key;
	tabs: Tab<Key>[];
}) => (
	<nav className="sb-tabs">
		{tabs.map((t) => {
			const shared = {
				className: t.key === tab ? "active" : undefined,
				title: t.title,
				onClick: (event: MouseEvent<HTMLElement>) => {
					if (event.metaKey || event.ctrlKey) {
						return;
					}
					event.preventDefault();
					event.currentTarget.scrollIntoView({
						behavior: "smooth",
						block: "nearest",
						inline: "center",
					});
					onPick(t);
				},
			};
			const words = (
				<>
					{t.text}
					{t.count ? <small>{t.count}</small> : null}
				</>
			);
			return t.href === undefined ? (
				<button key={t.key} type="button" {...shared}>
					{words}
				</button>
			) : (
				<a key={t.key} href={t.href} {...shared}>
					{words}
				</a>
			);
		})}
	</nav>
);
