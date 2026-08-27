import { useEffect, useRef } from 'react';
import styles from '../styles/QueryComponent.module.css';

interface VideoPreviewProps {
  id: string;
  description: string;
}

export function VideoPreview({ id, description }: VideoPreviewProps) {
  const videoRef = useRef<HTMLVideoElement>(null);

  useEffect(() => {
    if (videoRef.current) {
      videoRef.current.load();
    }
  }, [id]);

  return (
    <div className={styles.videoPreviewContainer}>
      <h4>DESCRIPTION</h4>
      <div className={styles.descriptionText}>
        <p>{description}</p>
      </div>

      <div className={styles.videoWrapper}>
        <video 
          ref={videoRef}
          controls 
          autoPlay 
          loop 
          muted 
          className={styles.videoElement}
        >
          <source src={`/${id}.mp4`} type="video/mp4" />
          Your browser does not support the video tag.
        </video>
      </div>
    </div>
  );
}
