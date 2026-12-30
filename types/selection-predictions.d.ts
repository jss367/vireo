interface SelectionPredictionSuggestion {
  species: string;
  predicted_count?: number;
  keyworded_count?: number;
  acceptable_photo_count?: number;
  acceptable_keyworded_count?: number;
  acceptable_prediction_ids?: number[];
  predicted_photo_ids?: number[];
  ambiguous_photo_ids?: number[];
  whole_frame_photo_count?: number;
  ambiguous_prediction_ids?: number[];
  min_confidence?: number;
  max_confidence?: number;
}

interface SelectionPredictionMeta {
  threshold?: number;
  below_threshold_count?: number;
}
