import RefreshIcon from '@mui/icons-material/Refresh';
import {
  Box,
  Button,
  Chip,
  CircularProgress,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableRow,
  Typography
} from '@mui/material';
import type { TopicMetadata } from '../api/client';

interface TopicTableProps {
  topics: TopicMetadata[];
  selectedTopic: string | null;
  loading: boolean;
  onSelect: (topic: string) => void;
  onRefresh: () => void;
}

export const TopicTable = ({ topics, selectedTopic, loading, onSelect, onRefresh }: TopicTableProps) => {
  return (
    <Box className="topic-panel">
      <Box className="panel-title-row">
        <Box>
          <Typography variant="h5">Topics</Typography>
          <Typography variant="body2" color="text.secondary">
            Select one topic to generate ClickHouse ingestion DDL.
          </Typography>
        </Box>
        <Button startIcon={<RefreshIcon />} onClick={onRefresh} variant="outlined">
          Refresh
        </Button>
      </Box>

      {loading ? (
        <Box className="center-state">
          <CircularProgress size={28} />
          <Typography variant="body2" color="text.secondary">
            Loading Kafka topics...
          </Typography>
        </Box>
      ) : (
        <Table size="small" stickyHeader>
          <TableHead>
            <TableRow>
              <TableCell>Topic</TableCell>
              <TableCell align="right">Partitions</TableCell>
              <TableCell>Schema</TableCell>
              <TableCell>Status</TableCell>
            </TableRow>
          </TableHead>
          <TableBody>
            {topics.map((topic) => (
              <TableRow
                hover
                key={topic.name}
                selected={topic.name === selectedTopic}
                onClick={() => onSelect(topic.name)}
                className="topic-row"
              >
                <TableCell className="topic-name">{topic.name}</TableCell>
                <TableCell align="right">{topic.partitions}</TableCell>
                <TableCell>JSONEachRow</TableCell>
                <TableCell>
                  <Chip size="small" color="success" label={topic.status} />
                </TableCell>
              </TableRow>
            ))}
            {topics.length === 0 && (
              <TableRow>
                <TableCell colSpan={4}>
                  <Box className="empty-state">
                    <Typography variant="body2" color="text.secondary">
                      No topics loaded. Check Kafka connectivity or refresh the cluster.
                    </Typography>
                  </Box>
                </TableCell>
              </TableRow>
            )}
          </TableBody>
        </Table>
      )}
    </Box>
  );
};
