import {render, screen} from '@testing-library/react';
import {MemoryRouter} from 'react-router-dom';

import {
  buildAssetKey,
  buildExecutionStepProgressEvent,
  buildExecutionStepStartEvent,
  buildExternalRunLaunchedEvent,
} from '../../graphql/builders';
import {DagsterEventType} from '../../graphql/types';
import {LogLevel} from '../LogLevel';
import {LogsRowStructuredContent} from '../LogsRowStructuredContent';
import {EMPTY_RUN_METADATA} from '../RunMetadataProvider';
import {filterLogs} from '../filterLogs';

describe('LogsRowStructuredContent for an external run launch', () => {
  it('links every asset the external run covers, at its current state', () => {
    render(
      <MemoryRouter>
        <LogsRowStructuredContent
          node={buildExternalRunLaunchedEvent({
            message: 'Launched external run abc-123 via prefect.',
            eventType: DagsterEventType.EXTERNAL_RUN_LAUNCHED,
            timestamp: '1000',
            metadataEntries: [],
            assetKeys: [buildAssetKey({path: ['orders']}), buildAssetKey({path: ['customers']})],
          })}
          metadata={EMPTY_RUN_METADATA}
        />
      </MemoryRouter>,
    );

    expect(screen.getByText('orders')).toBeVisible();
    expect(screen.getByText('customers')).toBeVisible();
    const assetLinks = screen.getAllByRole('link', {name: 'View Asset'});
    expect(assetLinks.map((link) => link.getAttribute('href'))).toEqual([
      '/assets/orders',
      '/assets/customers',
    ]);
  });

  it('renders no asset table for a launch that covers no assets', () => {
    render(
      <MemoryRouter>
        <LogsRowStructuredContent
          node={buildExternalRunLaunchedEvent({
            message: 'Launched external run abc-123 via prefect.',
            eventType: DagsterEventType.EXTERNAL_RUN_LAUNCHED,
            timestamp: '1000',
            metadataEntries: [],
            assetKeys: [],
          })}
          metadata={EMPTY_RUN_METADATA}
        />
      </MemoryRouter>,
    );

    expect(screen.getByText('Launched external run abc-123 via prefect.')).toBeVisible();
    expect(screen.queryByRole('table')).toBeNull();
  });
});

describe('LogsRowStructuredContent & filterLogs for step progress events', () => {
  it('renders a compact STEP_PROGRESS row', () => {
    render(
      <MemoryRouter>
        <LogsRowStructuredContent
          node={buildExecutionStepProgressEvent({
            message: 'train: 25% (30/120 blocks) - 1.5/s',
            eventType: DagsterEventType.STEP_PROGRESS,
            timestamp: '1000',
            label: 'train',
            completed: 30,
            total: 120,
            unit: 'blocks',
            description: '1.5/s',
          })}
          metadata={EMPTY_RUN_METADATA}
        />
      </MemoryRouter>,
    );

    expect(screen.getByText('STEP_PROGRESS')).toBeVisible();
    expect(screen.getByText('train: 25% · 30/120 blocks · 1.5/s')).toBeVisible();
  });

  it('hides STEP_PROGRESS by default unless DEBUG or type:STEP_PROGRESS is enabled', () => {
    const startEvent = {
      ...buildExecutionStepStartEvent({
        timestamp: '1000',
        stepKey: 'my_step',
        eventType: DagsterEventType.STEP_START,
      }),
      clientsideKey: 'k1',
    };
    const progressEvent = {
      ...buildExecutionStepProgressEvent({
        timestamp: '2000',
        stepKey: 'my_step',
        eventType: DagsterEventType.STEP_PROGRESS,
        completed: 5,
        total: 10,
      }),
      clientsideKey: 'k2',
    };
    const logs = {
      allNodeChunks: [[startEvent, progressEvent]],
      counts: {
        [LogLevel.DEBUG]: 1,
        [LogLevel.INFO]: 0,
        [LogLevel.WARNING]: 0,
        [LogLevel.ERROR]: 0,
        [LogLevel.CRITICAL]: 0,
        [LogLevel.EVENT]: 1,
      },
      loading: false,
    };

    const defaultFiltered = filterLogs(
      logs,
      {
        sinceTime: 0,
        focusedTime: 0,
        logQuery: [],
        levels: {[LogLevel.EVENT]: true, [LogLevel.DEBUG]: false},
      },
      [],
    );
    expect(defaultFiltered).toEqual([startEvent]);

    const debugFiltered = filterLogs(
      logs,
      {
        sinceTime: 0,
        focusedTime: 0,
        logQuery: [],
        levels: {[LogLevel.EVENT]: true, [LogLevel.DEBUG]: true},
      },
      [],
    );
    expect(debugFiltered).toEqual([startEvent, progressEvent]);

    const explicitTypeFiltered = filterLogs(
      logs,
      {
        sinceTime: 0,
        focusedTime: 0,
        logQuery: [{token: 'type', value: DagsterEventType.STEP_PROGRESS}],
        levels: {[LogLevel.EVENT]: true, [LogLevel.DEBUG]: false},
      },
      [],
    );
    expect(explicitTypeFiltered).toEqual([progressEvent]);
  });
});
