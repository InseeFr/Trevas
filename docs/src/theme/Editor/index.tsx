import React, { memo, useMemo, useState, useEffect } from 'react';
import BrowserOnly from '@docusaurus/BrowserOnly';

export type Props = {
	script: string;
};

const VtlPlaygroundEditor = memo(function VtlPlaygroundEditor({ script }: Props) {
	const [ready, setReady] = useState<{
		Editor: React.ComponentType<any>;
		tools: any;
	} | null>(null);

	useEffect(() => {
		const { AntlrEditor } = require('@making-sense/antlr-editor');
		const VTLTools = require('@making-sense/vtl-2-1-antlr-tools-ts');
		const monacoTools = require('@making-sense/vtl-2-1-monaco-tools-ts');
		setReady({
			Editor: AntlrEditor,
			tools: {
				...VTLTools,
				getSuggestionsFromRange: monacoTools.getSuggestionsFromRange,
				monarchDefinition: monacoTools.monarchDefinition,
			},
		});
	}, []);

	const options = useMemo(
		() => ({
			minimap: { enabled: false },
			lineNumbers: 'off' as const,
			fixedOverflowWidgets: true,
			hover: { enabled: true, above: true },
		}),
		[]
	);

	if (!ready) {
		return <div style={{ height: '160px' }} />;
	}

	const Editor = ready.Editor;
	return (
		<Editor
			script={script}
			tools={ready.tools}
			height="160px"
			displayFooter={false}
			shortcuts={{}}
			options={options}
		/>
	);
});

const Editor = memo(function Editor({ script }: Props) {
	return (
		<BrowserOnly fallback={<div style={{ height: '160px' }} />}>
			{() => <VtlPlaygroundEditor script={script} />}
		</BrowserOnly>
	);
});

export default Editor;
