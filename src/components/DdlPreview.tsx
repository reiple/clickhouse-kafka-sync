import CodeIcon from '@mui/icons-material/Code';
import { Box, CircularProgress, Divider, Typography } from '@mui/material';
import type { DdlResult } from '../../server/types';

interface DdlPreviewProps {
  ddl: DdlResult | null;
  loading: boolean;
}

export const DdlPreview = ({ ddl, loading }: DdlPreviewProps) => {
  return (
    <Box className="ddl-panel">
      <Box className="panel-title-row compact">
        <Box>
          <Typography variant="h6">Generated DDL</Typography>
          <Typography variant="body2" color="text.secondary">
            Statements are executed from top to bottom.
          </Typography>
        </Box>
        <CodeIcon color="primary" />
      </Box>

      <Divider />

      {loading && (
        <Box className="center-state">
          <CircularProgress size={24} />
          <Typography variant="body2" color="text.secondary">
            Generating SQL...
          </Typography>
        </Box>
      )}

      {!loading && !ddl && (
        <Box className="empty-state tall">
          <Typography variant="body2" color="text.secondary">
            Select a topic to preview ClickHouse DDL.
          </Typography>
        </Box>
      )}

      {!loading && ddl && (
        <Box className="ddl-list">
          {ddl.statements.map((statement, index) => (
            <Box className="sql-block" key={`${statement.kind}-${statement.name}`}>
              <Box className="sql-block-header">
                <Typography variant="caption">{index + 1}</Typography>
                <Typography variant="subtitle2">{statement.name}</Typography>
              </Box>
              <pre>{statement.sql}</pre>
            </Box>
          ))}
        </Box>
      )}
    </Box>
  );
};
