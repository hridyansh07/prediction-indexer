import '@fontsource-variable/archivo/wdth.css';
import './maker.css';
import { Navigate, Route, Routes } from 'react-router-dom';
import { DecisionPage } from './decision-page';
import { GamePage } from './game-page';
import { GamesPage } from './games-page';
import { HedgingPage } from './hedging-page';
import { MakerLayout } from './layout';
import { ResultsPage } from './results-page';
import { RiskPage } from './risk-page';

export default function MakerReport() {
  return (
    <Routes>
      <Route element={<MakerLayout />}>
        <Route index element={<DecisionPage />} />
        <Route path="results" element={<ResultsPage />} />
        <Route path="hedging" element={<HedgingPage />} />
        <Route path="risk" element={<RiskPage />} />
        <Route path="games" element={<GamesPage />} />
        <Route path="games/:key" element={<GamePage />} />
        <Route path="*" element={<Navigate to="/maker" replace />} />
      </Route>
    </Routes>
  );
}
