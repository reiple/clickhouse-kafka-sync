import StorageIcon from '@mui/icons-material/Storage';
import {
  Box,
  Chip,
  List,
  ListItemButton,
  ListItemIcon,
  ListItemText,
  Typography
} from '@mui/material';
import type { PublicKafkaCluster } from '../api/client';

interface ClusterSidebarProps {
  clusters: PublicKafkaCluster[];
  selectedClusterId: string | null;
  onSelect: (clusterId: string) => void;
}

export const ClusterSidebar = ({ clusters, selectedClusterId, onSelect }: ClusterSidebarProps) => {
  return (
    <Box className="cluster-sidebar">
      <Box className="sidebar-heading">
        <Typography variant="h6">Kafka Clusters</Typography>
        <Chip size="small" label={`${clusters.length} configured`} />
      </Box>

      <List disablePadding>
        {clusters.map((cluster) => (
          <ListItemButton
            key={cluster.id}
            selected={cluster.id === selectedClusterId}
            onClick={() => onSelect(cluster.id)}
            className="cluster-row"
          >
            <ListItemIcon>
              <span className="status-dot" />
              <StorageIcon fontSize="small" />
            </ListItemIcon>
            <ListItemText
              primary={cluster.name}
              secondary={`${cluster.brokers.length} broker${cluster.brokers.length > 1 ? 's' : ''}`}
            />
          </ListItemButton>
        ))}
      </List>
    </Box>
  );
};
