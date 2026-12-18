import {LogLevel} from './LogLevel';
import {LogNode} from './types';

export const logNodeLevel = (node: LogNode): LogLevel => {
  if (node.__typename === 'LogMessageEvent') {
    return node.level;
  }
  if (node.__typename === 'ExecutionStepProgressEvent') {
    return LogLevel.DEBUG;
  }
  return LogLevel.EVENT;
};
