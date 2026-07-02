import CheckCircleIcon from '@mui/icons-material/CheckCircle';
import ErrorIcon from '@mui/icons-material/Error';
import PlayArrowIcon from '@mui/icons-material/PlayArrow';
import RuleIcon from '@mui/icons-material/Rule';
import {
  Alert,
  Box,
  Button,
  CircularProgress,
  Divider,
  Stack,
  Typography
} from '@mui/material';
import type { ExecutionRecord } from '../api/client';

interface ActionBarProps {
  selectedClusterId: string | null;
  selectedTopic: string | null;
  canCreate: boolean;
  executing: boolean;
  error: string | null;
  successMessage: string | null;
  executions: ExecutionRecord[];
  onValidate: () => void;
  onCreate: () => void;
}

export const ActionBar = ({
  selectedClusterId,
  selectedTopic,
  canCreate,
  executing,
  error,
  successMessage,
  executions,
  onValidate,
  onCreate
}: ActionBarProps) => {
  const latest = executions[0];

  return (
    <Box className="action-bar">
      <Stack direction="row" spacing={1.5} alignItems="center">
        <Button startIcon={<RuleIcon />} variant="outlined" onClick={onValidate}>
          Validate
        </Button>
        <Button
          startIcon={executing ? <CircularProgress size={18} color="inherit" /> : <PlayArrowIcon />}
          variant="contained"
          disabled={!canCreate || executing}
          onClick={onCreate}
        >
          Create Tables
        </Button>
      </Stack>

      <Divider orientation="vertical" flexItem />

      <Box className="execution-status">
        <Typography variant="caption" color="text.secondary">
          Selection
        </Typography>
        <Typography variant="body2">
          {selectedClusterId && selectedTopic ? `${selectedClusterId} / ${selectedTopic}` : 'No topic selected'}
        </Typography>
      </Box>

      {latest && (
        <Box className="execution-status">
          <Typography variant="caption" color="text.secondary">
            Latest run
          </Typography>
          <Stack direction="row" alignItems="center" spacing={0.75}>
            {latest.status === 'success' ? (
              <CheckCircleIcon color="success" fontSize="small" />
            ) : (
              <ErrorIcon color="error" fontSize="small" />
            )}
            <Typography variant="body2">
              {latest.clusterId} / {latest.topic}
            </Typography>
          </Stack>
        </Box>
      )}

      <Box className="alerts">
        {error && (
          <Alert severity="error" variant="outlined">
            {error}
          </Alert>
        )}
        {successMessage && (
          <Alert severity="success" variant="outlined">
            {successMessage}
          </Alert>
        )}
      </Box>
    </Box>
  );
};
