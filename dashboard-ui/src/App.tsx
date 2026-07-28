import React from 'react'
import { Routes, Route, Navigate } from 'react-router-dom'
import Layout    from './components/Layout'
import Overview  from './pages/Overview'
import Documents from './pages/Documents'
import Gallery   from './pages/Gallery'
import Reports   from './pages/Reports'
import Pipeline  from './pages/Pipeline'

export default function App() {
  return (
    <Routes>
      <Route element={<Layout />}>
        <Route index           element={<Overview  />} />
        <Route path="documents" element={<Documents />} />
        <Route path="gallery"   element={<Gallery   />} />
        <Route path="reports"   element={<Reports   />} />
        <Route path="pipeline"  element={<Pipeline  />} />
        <Route path="*"         element={<Navigate to="/" replace />} />
      </Route>
    </Routes>
  )
}
