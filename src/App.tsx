import { useEffect } from 'react';
import { Box, CssBaseline, ThemeProvider, Typography, createTheme } from '@mui/material';
import { ActionBar } from './components/ActionBar';
import { ClusterSidebar } from './components/ClusterSidebar';
import { DdlPreview } from './components/DdlPreview';
import { TopicTable } from './components/TopicTable';
import { useAppStore } from './store/useAppStore';

const theme = createTheme({
  palette: {
    mode: 'light',
    primary: {
      main: '#087f83'
    },
    background: {
      default: '#f6f8fb',
      paper: '#ffffff'
    },
    text: {
      primary: '#16212b',
      secondary: '#607080'
    }
  },
  shape: {
    borderRadius: 8
  },
  typography: {
    fontFamily:
      'Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif',
    button: {
      textTransform: 'none',
      fontWeight: 700
    }
  },
  components: {
    MuiButton: {
      styleOverrides: {
        root: {
          borderRadius: 8
        }
      }
    }
  }
});

export default function App() {
  const {
    config,
    selectedClusterId,
    topics,
    selectedTopic,
    ddl,
    executions,
    loadingConfig,
    loadingTopics,
    loadingDdl,
    executing,
    error,
    successMessage,
    loadConfig,
    selectCluster,
    selectTopic,
    validateSelection,
    createTables
  } = useAppStore();

  useEffect(() => {
    void loadConfig();
  }, [loadConfig]);

  return (
    <ThemeProvider theme={theme}>
      <CssBaseline />
      <Box className="app-shell">
        <Box component="header" className="topbar">
          <Box>
            <Typography variant="h4">ClickHouse Kafka Sync</Typography>
            <Typography variant="body2" color="text.secondary">
              Provision Kafka Engine tables, materialized views, and distributed storage tables.
            </Typography>
          </Box>
          <Box className="clickhouse-target">
            <Typography variant="caption" color="text.secondary">
              ClickHouse Target
            </Typography>
            <Typography variant="body2">
              {config
                ? `${config.clickhouse.cluster} / ${config.clickhouse.database}`
                : loadingConfig
                  ? 'Loading...'
                  : 'Not configured'}
            </Typography>
          </Box>
        </Box>

        <Box className="workspace">
          <ClusterSidebar
            clusters={config?.kafkaClusters ?? []}
            selectedClusterId={selectedClusterId}
            onSelect={(clusterId) => void selectCluster(clusterId)}
          />

          <TopicTable
            topics={topics}
            selectedTopic={selectedTopic}
            loading={loadingTopics}
            onSelect={(topic) => void selectTopic(topic)}
            onRefresh={() => {
              if (selectedClusterId) {
                void selectCluster(selectedClusterId);
              }
            }}
          />

          <DdlPreview ddl={ddl} loading={loadingDdl} />
        </Box>

        <ActionBar
          selectedClusterId={selectedClusterId}
          selectedTopic={selectedTopic}
          canCreate={Boolean(ddl && selectedClusterId && selectedTopic)}
          executing={executing}
          error={error}
          successMessage={successMessage}
          executions={executions}
          onValidate={() => void validateSelection()}
          onCreate={() => void createTables()}
        />
      </Box>
    </ThemeProvider>
  );
}
