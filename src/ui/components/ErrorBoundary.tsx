import * as React from "react";
import Bugsnag from "@bugsnag/browser";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { reloadForStaleChunk } from "../util/staleChunk.ts";

const FallbackGlobal = ({ error, info }: { error: Error; info?: unknown }) => {
	console.log(error, info);
	// (A new version went live while this page was open - see staleChunk.ts.)
	React.useEffect(() => {
		reloadForStaleChunk(error);
	}, [error]);
	useTitleBar({
		title: "Error",
		hideNewWindow: true,
	});
	return (
		<>
			<p>{error.message}</p>
			<pre>{error.stack}</pre>
		</>
	);
};

const FallbackLocal = ({ error, info }: { error: Error; info?: unknown }) => {
	console.log(error, info);
	React.useEffect(() => {
		reloadForStaleChunk(error);
	}, [error]);
	return (
		<p>
			<span className="text-danger">Error:</span> {error.message}
		</p>
	);
};

const ErrorBoundaryBugsnag =
	Bugsnag.getPlugin("react")!.createErrorBoundary(React);

export const ErrorBoundary = ({
	children,
	local,
}: {
	children: React.ReactNode;
	local?: boolean;
}) => {
	return (
		<ErrorBoundaryBugsnag
			FallbackComponent={local ? FallbackLocal : FallbackGlobal}
		>
			{children}
		</ErrorBoundaryBugsnag>
	);
};
