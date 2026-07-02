import { create } from 'zustand';
import type { DdlResult } from '../../server/types';
import {
  executeDdl,
  fetchConfig,
  fetchExecutions,
  fetchTopics,
  previewDdl,
  type ExecutionRecord,
  type PublicConfig,
  type TopicMetadata
} from '../api/client';

interface AppState {
  config: PublicConfig | null;
  selectedClusterId: string | null;
  topics: TopicMetadata[];
  selectedTopic: string | null;
  ddl: DdlResult | null;
  executions: ExecutionRecord[];
  loadingConfig: boolean;
  loadingTopics: boolean;
  loadingDdl: boolean;
  executing: boolean;
  error: string | null;
  successMessage: string | null;
  loadConfig: () => Promise<void>;
  selectCluster: (clusterId: string) => Promise<void>;
  selectTopic: (topic: string) => Promise<void>;
  validateSelection: () => Promise<void>;
  createTables: () => Promise<void>;
  loadExecutions: () => Promise<void>;
}

export const useAppStore = create<AppState>((set, get) => ({
  config: null,
  selectedClusterId: null,
  topics: [],
  selectedTopic: null,
  ddl: null,
  executions: [],
  loadingConfig: false,
  loadingTopics: false,
  loadingDdl: false,
  executing: false,
  error: null,
  successMessage: null,

  loadConfig: async () => {
    set({ loadingConfig: true, error: null });
    try {
      const config = await fetchConfig();
      const selectedClusterId = config.kafkaClusters[0]?.id ?? null;
      set({ config, selectedClusterId, loadingConfig: false });

      if (selectedClusterId) {
        await get().selectCluster(selectedClusterId);
      }
      await get().loadExecutions();
    } catch (error) {
      set({
        loadingConfig: false,
        error: error instanceof Error ? error.message : '설정을 불러오지 못했습니다.'
      });
    }
  },

  selectCluster: async (clusterId: string) => {
    set({
      selectedClusterId: clusterId,
      topics: [],
      selectedTopic: null,
      ddl: null,
      loadingTopics: true,
      error: null,
      successMessage: null
    });

    try {
      const topics = await fetchTopics(clusterId);
      set({ topics, loadingTopics: false });
    } catch (error) {
      set({
        loadingTopics: false,
        error: error instanceof Error ? error.message : 'Topic 목록을 불러오지 못했습니다.'
      });
    }
  },

  selectTopic: async (topic: string) => {
    const clusterId = get().selectedClusterId;

    if (!clusterId) {
      return;
    }

    set({ selectedTopic: topic, ddl: null, loadingDdl: true, error: null, successMessage: null });

    try {
      const ddl = await previewDdl(clusterId, topic);
      set({ ddl, loadingDdl: false });
    } catch (error) {
      set({
        loadingDdl: false,
        error: error instanceof Error ? error.message : 'DDL을 생성하지 못했습니다.'
      });
    }
  },

  validateSelection: async () => {
    const { selectedClusterId, selectedTopic, selectTopic } = get();

    if (!selectedClusterId || !selectedTopic) {
      set({ error: 'Kafka 클러스터와 topic을 먼저 선택하세요.' });
      return;
    }

    await selectTopic(selectedTopic);
    set({ successMessage: 'DDL 생성 검증이 완료되었습니다.' });
  },

  createTables: async () => {
    const { selectedClusterId, selectedTopic } = get();

    if (!selectedClusterId || !selectedTopic) {
      set({ error: 'Kafka 클러스터와 topic을 먼저 선택하세요.' });
      return;
    }

    set({ executing: true, error: null, successMessage: null });

    try {
      const ddl = await executeDdl(selectedClusterId, selectedTopic);
      set({
        ddl,
        executing: false,
        successMessage: 'ClickHouse 테이블 생성 요청이 완료되었습니다.'
      });
      await get().loadExecutions();
    } catch (error) {
      set({
        executing: false,
        error: error instanceof Error ? error.message : 'ClickHouse 테이블 생성에 실패했습니다.'
      });
      await get().loadExecutions();
    }
  },

  loadExecutions: async () => {
    try {
      const executions = await fetchExecutions();
      set({ executions });
    } catch {
      set({ executions: [] });
    }
  }
}));
