import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';
import { makerReport } from './maker-report-plugin';

export default defineConfig({
  plugins: [react(), makerReport(process.env.MAKER_REPORT_DIR)],
});
