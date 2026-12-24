import type { ReactNode } from "react";
import { GAME_NAME } from "../../common/constants.ts";
import useTitleBar from "../hooks/useTitleBar.tsx";

const Question = ({
	title,
	children,
}: {
	title: string;
	children: ReactNode;
}) => (
	<>
		<h2 className="mt-4">{title}</h2>
		{children}
	</>
);

// What the manual's FAQ is to the rest of the game.
const MultiplayerHelp = () => {
	useTitleBar({ title: "How Multiplayer Works" });

	return (
		<div style={{ maxWidth: 700 }}>
			<p>
				In a multiplayer league, you and your friends each run a team in the
				same league. The computer runs the teams nobody picked. To start one or
				join one, go to <a href="/multiplayer">Multiplayer</a>.
			</p>

			<Question title="Why do I need a Google account?">
				<p>
					{GAME_NAME} stores your leagues in your browser, not on a server.
					That's why it's free and you can have as many leagues as you want. But
					when friends play together, there has to be a copy online that
					everybody can reach. That copy goes in the Google account of whoever
					starts the league.
				</p>
				<p>
					Only the person who starts the league needs this. If you're joining a
					friend's league, all you need is the link.
				</p>
			</Question>

			<Question title="Is it really free?">
				<p>
					Yes. Google gives everybody some online storage for free, and you
					don't enter a credit card, so there's nothing to charge. There is a
					limit on how much a league can do in a day, but it's plenty for a
					group of friends. If you ever hit it, the league stops updating until
					the next day.
				</p>
			</Question>

			<Question title="How can I play on my phone and my computer?">
				<p>
					Open the league's link on the other device, and pick the team you
					already run. It asks if that's you, and then you have the league
					there, too. You can find the link in the league, under Tools &gt;
					Multiplayer.
				</p>
				<p>
					That's for playing a league you're in. To <b>start</b> new leagues
					from another device, that device has to know where your online storage
					is. On the device where you set it up, go to{" "}
					<a href="/multiplayer">Multiplayer</a> and click "Start leagues from
					another device too".
				</p>
			</Question>

			<Question title="Do we all have to be playing at the same time?">
				<p>
					No. Whatever you do is saved online right away, and your friends get
					it the next time they open the league. Nobody has to leave their
					computer on.
				</p>
			</Question>

			<Question title="Who sims the games?">
				<p>
					One person at a time is in charge of simming. It starts out as whoever
					created the league. When they sim a day, everybody gets the results.
					Anybody else can take over by going to Tools &gt; Multiplayer and
					clicking "Sim here".
				</p>
			</Question>

			<Question title="What is the Ready button?">
				<p>
					At times when everybody has something to do, like the draft and free
					agency, a Ready button shows up at the top. Click it when you're done
					with your moves. Once everybody is ready, the league moves on.
				</p>
			</Question>

			<Question title="Can I play a league I already have with friends?">
				<p>
					Yes. Open the league, go to Tools &gt; Multiplayer, and turn it on.
					You keep your team, and your friends pick from the others.
				</p>
			</Question>

			<Question title="Who can get into my league?">
				<p>
					Anybody who has the link, so only send it to people you want in the
					league. If somebody stops playing, whoever created the league can take
					their team back under Tools &gt; Multiplayer, and then somebody else
					can pick it.
				</p>
			</Question>

			<Question title="What does the setup do in my Google account?">
				<p>
					It makes one new project, called "Basketball GM leagues", with a small
					database in it. It doesn't use anything else in your account.{" "}
					<a href="/multiplayer_setup.py" target="_blank">
						Here is everything it does
					</a>
					, if you can read code.
				</p>
				<p>
					If you don't want it any more, you can{" "}
					<a
						href="https://console.cloud.google.com/cloud-resource-manager"
						target="_blank"
						rel="noopener noreferrer"
					>
						delete the project
					</a>
					. That takes your multiplayer leagues offline. Everybody still has
					their own copy in their browser.
				</p>
			</Question>

			<Question title="Do I get notifications on my phone?">
				<p>
					Not from the game itself in these leagues, sorry! But if you and your
					friends are on Discord, you can get them from there.
				</p>
			</Question>

			<Question title="Can the game post in our Discord server?">
				<p>
					Yes. In your league, go to Tools &gt; Multiplayer and click "Set up
					Discord". It's free and takes about a minute.
				</p>
				<p>
					Your server gets a forum with a post for all of the league's results,
					a post with the standings, and a post for every team and player.
					Follow the ones you like, and Discord notifies you when there's
					something new. Follow your own team, and you also hear when the league
					is waiting on you.
				</p>
				<p>
					The posts come from the game on your own devices, so they go out while
					somebody in the league has it open. It only goes one way: you can't
					make moves from Discord.
				</p>
			</Question>
		</div>
	);
};

export default MultiplayerHelp;
