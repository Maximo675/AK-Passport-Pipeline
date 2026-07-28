import React, { useEffect, useState } from 'react'
import { X } from 'lucide-react'
import PageHeader from '../components/PageHeader'
import { fetchGalleryCountries, fetchGalleryImages, galleryImageUrl } from '../api'

export default function Gallery() {
  const [countries, setCountries] = useState<string[]>([])
  const [selected,  setSelected]  = useState<string>('')
  const [images,    setImages]    = useState<string[]>([])
  const [loadingC,  setLoadingC]  = useState(true)
  const [loadingI,  setLoadingI]  = useState(false)
  const [lightbox,  setLightbox]  = useState<string | null>(null)

  // Load countries
  useEffect(() => {
    fetchGalleryCountries()
      .then(cs => {
        setCountries(cs)
        if (cs.length > 0) setSelected(cs[0])
      })
      .finally(() => setLoadingC(false))
  }, [])

  // Load images when country changes
  useEffect(() => {
    if (!selected) return
    setLoadingI(true)
    setImages([])
    fetchGalleryImages(selected)
      .then(setImages)
      .catch(() => setImages([]))
      .finally(() => setLoadingI(false))
  }, [selected])

  return (
    <div className="p-8 space-y-6">
      <PageHeader
        title="Galeria UV"
        subtitle="Visualize as imagens ultravioleta por país"
      />

      {/* Country picker */}
      <div className="px-8">
        {loadingC ? (
          <div className="w-48 h-9 bg-slate-200 animate-pulse rounded-lg" />
        ) : (
          <div className="flex flex-wrap gap-2">
            {countries.map(c => (
              <button
                key={c}
                onClick={() => setSelected(c)}
                className={`
                  px-3 py-1.5 rounded-lg text-sm font-medium transition-all
                  ${selected === c
                    ? 'bg-brand-600 text-white shadow-sm'
                    : 'bg-white text-slate-600 border border-slate-200 hover:border-brand-300 hover:text-brand-700'
                  }
                `}
              >
                {c}
              </button>
            ))}
          </div>
        )}
      </div>

      {/* Image grid */}
      <div className="px-8">
        {loadingI ? (
          <div className="grid grid-cols-2 sm:grid-cols-3 md:grid-cols-4 xl:grid-cols-6 gap-4">
            {Array.from({ length: 12 }).map((_, i) => (
              <div key={i} className="aspect-video bg-slate-200 animate-pulse rounded-xl" />
            ))}
          </div>
        ) : images.length === 0 ? (
          <div className="py-16 text-center text-slate-400 text-sm">
            Nenhuma imagem encontrada para <strong>{selected}</strong>
          </div>
        ) : (
          <>
            <p className="text-xs text-slate-400 mb-4">{images.length} imagens · {selected}</p>
            <div className="grid grid-cols-2 sm:grid-cols-3 md:grid-cols-4 xl:grid-cols-6 gap-4">
              {images.map(img => (
                <button
                  key={img}
                  onClick={() => setLightbox(img)}
                  className="group relative aspect-video overflow-hidden rounded-xl border border-slate-200 bg-slate-100 hover:border-brand-400 hover:shadow-md transition-all"
                >
                  <img
                    src={galleryImageUrl(selected, img)}
                    alt={img}
                    loading="lazy"
                    className="w-full h-full object-cover group-hover:scale-105 transition-transform duration-300"
                  />
                  <div className="absolute inset-0 bg-black/0 group-hover:bg-black/30 transition-colors flex items-end p-2 opacity-0 group-hover:opacity-100">
                    <span className="text-white text-[10px] truncate bg-black/50 rounded px-1 py-0.5 max-w-full">
                      {img}
                    </span>
                  </div>
                </button>
              ))}
            </div>
          </>
        )}
      </div>

      {/* Lightbox */}
      {lightbox && (
        <div
          className="fixed inset-0 z-50 bg-black/80 flex items-center justify-center p-4"
          onClick={() => setLightbox(null)}
        >
          <div className="relative max-w-4xl max-h-full" onClick={e => e.stopPropagation()}>
            <img
              src={galleryImageUrl(selected, lightbox)}
              alt={lightbox}
              className="max-w-full max-h-[85vh] rounded-xl object-contain shadow-2xl"
            />
            <button
              onClick={() => setLightbox(null)}
              className="absolute -top-3 -right-3 w-8 h-8 bg-white rounded-full flex items-center justify-center shadow-lg hover:bg-slate-100 transition-colors"
            >
              <X size={16} />
            </button>
            <p className="text-white/70 text-xs text-center mt-2">{lightbox}</p>
          </div>
        </div>
      )}
    </div>
  )
}
